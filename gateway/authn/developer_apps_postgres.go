package authn

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

const developerAppColumns = `id,name,developer_agent_id,status,revision,developer_canary_enabled,created_at,updated_at`

func (a *DeveloperApp) scan(row interface{ Scan(...any) error }) error {
	return row.Scan(&a.ID, &a.Name, &a.AgentID, &a.Status, &a.Revision, &a.CanaryEnabled, &a.CreatedAt, &a.UpdatedAt)
}

func (s DeveloperApps) developerAppError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return store.ErrNotFound
	}
	var state interface{ SQLState() string }
	if errors.As(err, &state) {
		switch state.SQLState() {
		case "23505", "40001", "40P01":
			return api.ErrConflict
		case "23514", "22001", "22021":
			return api.ErrInvalid
		}
	}
	// Never surface SQL details (e.g. a duplicate key digest).
	return s.Unavailable
}

func (s DeveloperApps) storeDeveloperApp(ctx context.Context, q DeveloperAppRequest, digest []byte) (DeveloperAppReply, error) {
	var out DeveloperAppReply
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return out, s.developerAppError(err)
	}
	defer tx.Rollback()
	var ownerID, region string
	err = tx.QueryRowContext(ctx, `SELECT id::text,data_region FROM users WHERE tenant_id=sha256(convert_to($1,'UTF8'))
     AND subject=$2 AND NOT erasing AND traffic_class='LIVE' FOR SHARE`, q.Owner.TenantID, q.Owner.UserID).Scan(&ownerID, &region)
	if errors.Is(err, sql.ErrNoRows) && q.Action == "list" {
		return DeveloperAppReply{Apps: []DeveloperApp{}}, nil
	}
	if err != nil {
		return out, s.developerAppError(err)
	}
	if q.Action == "list" {
		rows, err := tx.QueryContext(ctx, `SELECT `+developerAppColumns+` FROM tenant_apps
     WHERE developer_managed AND developer_user_id=$1 ORDER BY created_at DESC,id`, ownerID)
		if err != nil {
			return out, s.developerAppError(err)
		}
		defer rows.Close()
		out.Apps = []DeveloperApp{}
		for rows.Next() {
			var a DeveloperApp
			if err := a.scan(rows); err != nil {
				return out, s.developerAppError(err)
			}
			out.Apps = append(out.Apps, a)
		}
		return out, s.developerAppError(rows.Err())
	}
	var a DeveloperApp
	if q.Action == "create" {
		// The developer must own the active publication. Tenant visibility, an
		// installed binding or an operator grant does not imply delegation rights.
		var id string
		err = tx.QueryRowContext(ctx, `SELECT d.id FROM agent_definitions d
    JOIN agent_versions v ON v.agent_id=d.id AND v.version=d.latest_version
    WHERE d.id=$1 AND d.owner_user_id=$2 AND d.status='ACTIVE' AND d.visibility IN ('PRIVATE','PUBLIC')
      AND v.lifecycle_state='ACTIVE' AND NOT v.rolled_back FOR SHARE OF d,v`, q.Input.AgentID, ownerID).Scan(&id)
		if err != nil {
			return out, s.developerAppError(err)
		}
		err = a.scan(tx.QueryRowContext(ctx, `INSERT INTO tenant_apps
    (id,name,api_key_hash,allowed_agent_ids,status,developer_managed,developer_user_id,developer_agent_id,developer_canary_enabled,data_region)
    VALUES($1,$2,$3,jsonb_build_array($4::text),'ACTIVE',true,$5,$4,$6,$7) RETURNING `+developerAppColumns,
			"dev-"+s.NewID(), q.Input.Name, DeveloperAppVerifier(digest), id, ownerID, q.Input.CanaryEnabled, region))
	} else {
		err = a.scan(tx.QueryRowContext(ctx, `SELECT `+developerAppColumns+` FROM tenant_apps
    WHERE id=$1 AND developer_managed AND developer_user_id=$2 FOR UPDATE`, q.ID, ownerID))
		if err != nil {
			return out, s.developerAppError(err)
		}
		if a.Revision != q.Revision {
			return DeveloperAppReply{Stale: true}, nil
		}
		if a.Status != "ACTIVE" {
			return out, api.ErrConflict
		}
		if q.Action == "disable" {
			_, err = tx.ExecContext(ctx, `UPDATE tenant_apps SET status='DISABLED',revision=revision+1,updated_at=clock_timestamp() WHERE id=$1`, q.ID)
		} else {
			err = a.scan(tx.QueryRowContext(ctx, `UPDATE tenant_apps SET api_key_hash=$2,revision=revision+1,updated_at=clock_timestamp()
    WHERE id=$1 RETURNING `+developerAppColumns, q.ID, DeveloperAppVerifier(digest)))
		}
	}
	if err != nil {
		return out, s.developerAppError(err)
	}
	if q.Action != "disable" {
		var reserved bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM tenant_apps WHERE NOT developer_managed AND api_key_hash=$1)`, digest).Scan(&reserved); err != nil {
			return out, s.developerAppError(err)
		}
		if reserved {
			return out, api.ErrConflict
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO developer_app_key_history(app_id,revision,key_fingerprint) VALUES($1,$2,sha256($3::bytea))`, a.ID, a.Revision, digest)
		if err != nil {
			return out, s.developerAppError(err)
		}
		out.Apps = []DeveloperApp{a}
	}
	return out, s.developerAppError(tx.Commit())
}
