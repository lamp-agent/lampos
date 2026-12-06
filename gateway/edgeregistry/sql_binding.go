package edgeregistry

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

const eligibleSession = " WHERE s.id=$1 AND d.user_id=$2 AND s.status='ACTIVE' AND s.parent_session_id IS NULL AND s.app_id IS NULL"

func (s *sqlBackend) bind(ctx context.Context, o api.Scope, session string, t edge.Target) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		uid, err := s.ownerID(ctx, tx, o)
		if err != nil {
			return err
		}
		var dev, mount any
		if t.DeviceID != "" {
			d, err := s.lockDevice(ctx, tx, uid, t.DeviceID)
			if err != nil {
				return err
			}
			if d.status != edge.Active {
				return api.ErrForbidden
			}
			if d.onlineMount != "" && d.onlineMount != t.MountID {
				return api.ErrConflict
			}
			if err = s.activeMount(ctx, tx, t.DeviceID, t.MountID); err != nil {
				return err
			}
			dev, mount = t.DeviceID, t.MountID
		}
		var found int
		if err = tx.QueryRowContext(ctx, "SELECT 1 FROM sessions s JOIN dots d ON d.id=s.dot_id"+eligibleSession+" FOR UPDATE OF s", session, uid).Scan(&found); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE sessions SET target_edge_device_id=$1,target_mount_id=$2 WHERE id=$3", dev, mount, session)
		return err
	})
}

func (s *sqlBackend) binding(ctx context.Context, o api.Scope, session string) (sessionBinding, error) {
	uid, err := s.ownerID(ctx, s.db, o)
	if err != nil {
		return sessionBinding{}, err
	}
	q := "SELECT COALESCE(s.target_edge_device_id,''),COALESCE(s.target_mount_id,''),s.edge_binding_revision,m.status,dev.status,CASE WHEN dev.online_until>clock_timestamp() THEN dev.online_mount_id END FROM sessions s JOIN dots d ON d.id=s.dot_id LEFT JOIN edge_devices dev ON dev.id=s.target_edge_device_id AND dev.user_id=d.user_id LEFT JOIN edge_workspace_mounts m ON m.id=s.target_mount_id AND m.device_id=dev.id AND m.user_id=d.user_id" + eligibleSession
	var b sessionBinding
	t := &b.target
	var m, v, online sql.NullString
	err = s.db.QueryRowContext(ctx, q, session, uid).Scan(&t.DeviceID, &t.MountID, &b.revision, &m, &v, &online)
	if err != nil {
		return sessionBinding{}, storageErr(err)
	}
	if t.DeviceID != "" {
		if m.String != edge.Active || v.String != edge.Active {
			return sessionBinding{}, api.ErrForbidden
		}
		if online.Valid && online.String != t.MountID {
			return sessionBinding{}, api.ErrConflict
		}
	}
	return b, nil
}
