package edgeregistry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

func (s *sqlBackend) devices(ctx context.Context, o api.Scope) ([]edge.Device, error) {
	// One joined statement observes device, mount and presence in one snapshot.
	uid, err := s.ownerID(ctx, s.db, o)
	if errors.Is(err, api.ErrForbidden) {
		return []edge.Device{}, nil
	}
	if err != nil {
		return nil, err
	}
	q := "SELECT d.id,d.device_name,d.os_arch,d.status,d.last_seen_at,CASE WHEN d.online_until>clock_timestamp() AND d.status='ACTIVE' THEN d.online_mount_id END,m.id,m.alias,m.root_path_display,m.exec_policy,m.status,m.capabilities FROM edge_devices d LEFT JOIN edge_workspace_mounts m ON m.device_id=d.id WHERE d.user_id=$1 ORDER BY d.id,m.alias"
	rows, err := s.db.QueryContext(ctx, q, uid)
	if err != nil {
		return nil, storageErr(err)
	}
	defer rows.Close()
	out := []edge.Device{}
	for rows.Next() {
		var d edge.Device
		var online, mid, alias, display, policy, status sql.NullString
		var raw []byte
		if err = rows.Scan(&d.DeviceID, &d.DeviceName, &d.OSArch, &d.Status, &d.LastSeenAt, &online, &mid, &alias, &display, &policy, &status, &raw); err != nil {
			return nil, storageErr(err)
		}
		if len(out) == 0 || out[len(out)-1].DeviceID != d.DeviceID {
			d.Online = online.Valid
			d.Mounts = []edge.Mount{}
			out = append(out, d)
		}
		if mid.Valid {
			m := edge.Mount{MountID: mid.String, DeviceID: d.DeviceID, Status: status.String, Online: status.String == edge.Active && online.String == mid.String, MountSpec: edge.MountSpec{Alias: alias.String, RootPathDisplay: display.String, ExecPolicy: policy.String}}
			if err := decodeMountCapabilities(raw, &m.MountSpec); err != nil {
				return nil, err
			}
			cur := &out[len(out)-1]
			cur.Mounts = append(cur.Mounts, m)
		}
	}
	return out, storageErr(rows.Err())
}

func decodeMountCapabilities(raw []byte, m *edge.MountSpec) error {
	if json.Unmarshal(raw, &m.Capabilities) != nil || !m.Capabilities.Read || m.ValidateCapabilities() != nil {
		return api.ErrForbidden
	}
	return nil
}

func (s *sqlBackend) mountCapabilities(ctx context.Context, o api.Scope, t edge.Target) (edge.Capabilities, error) {
	uid, err := s.ownerID(ctx, s.db, o)
	if err != nil {
		return edge.Capabilities{}, err
	}
	var spec edge.MountSpec
	var raw []byte
	const q = "SELECT m.exec_policy,m.capabilities FROM edge_workspace_mounts m JOIN edge_devices d ON d.id=m.device_id AND d.user_id=m.user_id WHERE m.user_id=$1 AND m.device_id=$2 AND m.id=$3 AND m.status='ACTIVE' AND d.status='ACTIVE' AND (d.online_until IS NULL OR d.online_until<=clock_timestamp() OR d.online_mount_id=m.id)"
	if err := s.db.QueryRowContext(ctx, q, uid, t.DeviceID, t.MountID).Scan(&spec.ExecPolicy, &raw); err != nil {
		return edge.Capabilities{}, storageErr(err)
	}
	if err := decodeMountCapabilities(raw, &spec); err != nil {
		return edge.Capabilities{}, err
	}
	return spec.Capabilities, nil
}

func (s *sqlBackend) identity(ctx context.Context, id string) (edge.Identity, error) {
	var v edge.Identity
	var g, c, m sql.NullString
	var online bool
	var policy sql.NullString
	var raw []byte
	q := "SELECT d.tenant_subject,u.subject,d.ed25519_public_key,d.connected_gateway_id,d.connection_id,d.online_mount_id,COALESCE(d.online_until>clock_timestamp(),false),m.exec_policy,m.capabilities FROM edge_devices d JOIN users u ON u.id=d.user_id LEFT JOIN edge_workspace_mounts m ON m.id=d.online_mount_id AND m.device_id=d.id AND m.user_id=d.user_id AND m.status='ACTIVE' WHERE d.id=$1 AND d.status='ACTIVE'"
	err := s.db.QueryRowContext(ctx, q, id).Scan(&v.Owner.TenantID, &v.Owner.UserID, &v.PublicKey, &g, &c, &m, &online, &policy, &raw)
	if err != nil {
		return edge.Identity{}, storageErr(err)
	}
	if online {
		spec := edge.MountSpec{ExecPolicy: policy.String}
		if err := decodeMountCapabilities(raw, &spec); err != nil {
			return edge.Identity{}, err
		}
		v.Capabilities = spec.Capabilities
		v.GatewayID = g.String
		v.ConnectionID = c.String
		v.MountID = m.String
	}
	return v, nil
}

type deviceState struct{ status, onlineMount, gateway, conn string }

func (s *sqlBackend) lockDevice(ctx context.Context, tx *sql.Tx, uid, id string) (deviceState, error) {
	var d deviceState
	q := "SELECT status,CASE WHEN online_until>clock_timestamp() THEN COALESCE(online_mount_id,'') ELSE '' END,COALESCE(connected_gateway_id,''),COALESCE(connection_id,'') FROM edge_devices WHERE id=$1 AND user_id=$2 FOR UPDATE"
	err := tx.QueryRowContext(ctx, q, id, uid).Scan(&d.status, &d.onlineMount, &d.gateway, &d.conn)
	return d, err
}

func (s *sqlBackend) withDevice(ctx context.Context, o api.Scope, id string, fn func(*sql.Tx, string, deviceState) error) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		uid, err := s.ownerID(ctx, tx, o)
		if err != nil {
			return err
		}
		d, err := s.lockDevice(ctx, tx, uid, id)
		if err != nil {
			return err
		}
		return fn(tx, uid, d)
	})
}

const clearPresence = "connected_gateway_id=NULL,connection_id=NULL,online_mount_id=NULL,online_until=NULL"

func (s *sqlBackend) revoke(ctx context.Context, o api.Scope, id string) error {
	return s.withDevice(ctx, o, id, func(tx *sql.Tx, uid string, d deviceState) error {
		if d.status == edge.Revoked {
			return nil
		}
		_, err := tx.ExecContext(ctx, "UPDATE edge_devices SET status='REVOKED',"+clearPresence+",updated_at=clock_timestamp() WHERE id=$1", id)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE edge_workspace_mounts SET status='REVOKED',updated_at=clock_timestamp() WHERE device_id=$1", id)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE sessions SET target_edge_device_id=NULL,target_mount_id=NULL WHERE target_edge_device_id=$1", id)
		return err
	})
}

func (s *sqlBackend) mount(ctx context.Context, o api.Scope, device string, input edge.MountSpec) (edge.Mount, error) {
	raw, err := json.Marshal(input.Capabilities)
	if err != nil {
		return edge.Mount{}, err
	}
	m := edge.Mount{DeviceID: device, MountID: edge.MountID(device, input.Alias), Status: edge.Active, MountSpec: input}
	err = s.withDevice(ctx, o, device, func(tx *sql.Tx, uid string, d deviceState) error {
		if d.status != edge.Active {
			return api.ErrForbidden
		}
		var status, display string
		var matches bool
		err := tx.QueryRowContext(ctx, "SELECT status,root_path_display,capabilities=$3::jsonb AND exec_policy=$4 FROM edge_workspace_mounts WHERE id=$1 AND device_id=$2 FOR UPDATE", m.MountID, device, string(raw), input.ExecPolicy).Scan(&status, &display, &matches)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			_, err = tx.ExecContext(ctx, "INSERT INTO edge_workspace_mounts(id,device_id,user_id,alias,root_path_display,exec_policy,capabilities) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb)", m.MountID, device, uid, input.Alias, input.RootPathDisplay, input.ExecPolicy, string(raw))
		case err != nil:
			return err
		case status != edge.Active:
			return api.ErrForbidden
		case display != input.RootPathDisplay:
			return api.ErrConflict
		case !matches:
			if _, err = tx.ExecContext(ctx, "UPDATE edge_workspace_mounts SET capabilities=$2::jsonb, exec_policy=$3, updated_at=clock_timestamp() WHERE id=$1", m.MountID, string(raw), input.ExecPolicy); err != nil {
				return err
			}
			if d.onlineMount == m.MountID {
				_, err = tx.ExecContext(ctx, "UPDATE edge_devices SET "+clearPresence+",updated_at=clock_timestamp() WHERE id=$1", device)
				d.onlineMount = ""
			}
		}
		m.Online = d.onlineMount == m.MountID
		return err
	})
	if err != nil {
		return edge.Mount{}, err
	}
	return m, nil
}

func (s *sqlBackend) revokeMount(ctx context.Context, o api.Scope, device, id string) error {
	return s.withDevice(ctx, o, device, func(tx *sql.Tx, uid string, d deviceState) error {
		var status string
		err := tx.QueryRowContext(ctx, "SELECT status FROM edge_workspace_mounts WHERE device_id=$1 AND id=$2 FOR UPDATE", device, id).Scan(&status)
		if err != nil {
			return err
		}
		if status == edge.Revoked {
			return nil
		}
		if _, err = tx.ExecContext(ctx, "UPDATE edge_workspace_mounts SET status='REVOKED',updated_at=clock_timestamp() WHERE id=$1", id); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "UPDATE edge_devices SET "+clearPresence+",updated_at=clock_timestamp() WHERE id=$1 AND online_mount_id=$2", device, id); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE sessions SET target_edge_device_id=NULL,target_mount_id=NULL WHERE target_edge_device_id=$1 AND target_mount_id=$2", device, id)
		return err
	})
}

func (s *sqlBackend) activeMount(ctx context.Context, tx *sql.Tx, dev, id string) error {
	var active int
	return tx.QueryRowContext(ctx, "SELECT 1 FROM edge_workspace_mounts WHERE device_id=$1 AND id=$2 AND status='ACTIVE'", dev, id).Scan(&active)
}

func (s *sqlBackend) presence(ctx context.Context, o api.Scope, device, gateway, conn, mount string, expires time.Time, action string, caps edge.Capabilities) error {
	return s.withDevice(ctx, o, device, func(tx *sql.Tx, uid string, d deviceState) error {
		if d.status != edge.Active {
			return api.ErrForbidden
		}
		if action == "connect" {
			var spec edge.MountSpec
			var raw []byte
			if err := tx.QueryRowContext(ctx, "SELECT exec_policy,capabilities FROM edge_workspace_mounts WHERE device_id=$1 AND id=$2 AND status='ACTIVE'", device, mount).Scan(&spec.ExecPolicy, &raw); err != nil {
				return err
			}
			if decodeMountCapabilities(raw, &spec) != nil || !sameCapabilities(spec.Capabilities, caps) {
				return api.ErrForbidden
			}
		} else if err := s.activeMount(ctx, tx, device, mount); err != nil {
			return err
		}
		if action != "connect" && (d.gateway != gateway || d.conn != conn || d.onlineMount != mount) {
			return api.ErrConflict
		}
		if action == "disconnect" {
			_, err := tx.ExecContext(ctx, "UPDATE edge_devices SET "+clearPresence+",last_seen_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=$1", device)
			return err
		}
		q := "UPDATE edge_devices SET connected_gateway_id=$1,connection_id=$2,online_mount_id=$3,online_until=$4,last_seen_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=$5 AND $6>clock_timestamp()"
		return matched(tx.ExecContext(ctx, q, gateway, conn, mount, expires.UTC(), device, expires.UTC()))
	})
}
