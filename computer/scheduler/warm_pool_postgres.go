package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// Quota is shared across schedulers. A mismatched replica cannot raise the
// fleet's limit or silently resize resources already reserved for warm workers.
func poolPolicy(ctx context.Context, tx *sql.Tx, c PoolConfig, lock bool) error {
	q := "SELECT config_hash FROM computer_pool_policies WHERE fleet=$1"
	if lock {
		q += " FOR UPDATE"
	}
	var digest string
	err := tx.QueryRowContext(ctx, q, c.Fleet).Scan(&digest)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err = tx.ExecContext(ctx, `INSERT INTO computer_pool_policies(fleet,config_hash) VALUES($1,$2) ON CONFLICT DO NOTHING`, c.Fleet, c.digest()); err != nil {
			return err
		}
		err = tx.QueryRowContext(ctx, q, c.Fleet).Scan(&digest)
	}
	if err != nil {
		return err
	}
	if digest != c.digest() {
		return api.ErrConflict
	}
	return nil
}

func (p *Postgres) planSlot(ctx context.Context, c PoolConfig, id string) (poolSlot, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return poolSlot{}, err
	}
	defer tx.Rollback()
	if err := poolPolicy(ctx, tx, c, true); err != nil {
		return poolSlot{}, err
	}
	// Retain the actual resource and its capacity charge until the node
	// positively acknowledges destruction, even after lease or host loss.
	_, err = tx.ExecContext(ctx, `UPDATE computer_pool_slots s SET state='retiring',not_before=clock_timestamp(),changed_at=clock_timestamp()
		WHERE fleet=$1 AND ((state='leased' AND not_before<=clock_timestamp()) OR
		(state='ready' AND NOT EXISTS(SELECT 1 FROM computer_nodes n WHERE n.node_id=s.node_id AND NOT n.draining AND
			n.cpu_capacity-n.other_cpu>=n.reserved_cpu AND n.memory_capacity-n.other_memory>=n.reserved_memory AND n.disk_capacity-n.other_disk>=n.reserved_disk AND
			n.last_heartbeat > clock_timestamp()-$2::bigint*interval '1 microsecond' AND n.last_heartbeat<=clock_timestamp())))`, c.Fleet, p.cfg.HeartbeatTTL.Microseconds())
	if err != nil {
		return poolSlot{}, err
	}
	var s poolSlot
	err = tx.QueryRowContext(ctx, `SELECT id,node_id,state,generation FROM computer_pool_slots
		WHERE fleet=$1 AND state IN ('building','retiring') AND not_before<=clock_timestamp()
		ORDER BY not_before,id LIMIT 1 FOR UPDATE SKIP LOCKED`, c.Fleet).Scan(&s.id, &s.node, &s.state, &s.generation)
	if errors.Is(err, sql.ErrNoRows) {
		var total, standby int
		if err = tx.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE state IN ('ready','building')) FROM computer_pool_slots WHERE fleet=$1 AND state<>'released'`, c.Fleet).Scan(&total, &standby); err != nil {
			return poolSlot{}, err
		}
		if total >= c.MaxWorkers || standby >= c.TargetReady {
			return poolSlot{}, tx.Commit()
		}
		s = poolSlot{id: id, state: building}
		if _, err = tx.ExecContext(ctx, `INSERT INTO computer_pool_slots(id,fleet,state,operation_id) VALUES($1,$2,'building',$1)`, id, c.Fleet); err != nil {
			return poolSlot{}, err
		}
	} else if err != nil {
		return poolSlot{}, err
	}
	s.generation++
	_, err = tx.ExecContext(ctx, `UPDATE computer_pool_slots SET generation=$2,not_before=clock_timestamp()+$3::bigint*interval '1 microsecond',changed_at=clock_timestamp() WHERE id=$1`, s.id, s.generation, actionVisibility.Microseconds())
	if err != nil {
		return poolSlot{}, err
	}
	return s, tx.Commit()
}

func (p *Postgres) recordSlot(ctx context.Context, c PoolConfig, s poolSlot, state, node string, delay time.Duration) error {
	res, err := p.db.ExecContext(ctx, `UPDATE computer_pool_slots SET state=$5,node_id=$6,not_before=clock_timestamp()+$7::bigint*interval '1 microsecond',changed_at=clock_timestamp()
		WHERE id=$1 AND fleet=$2 AND state=$3 AND generation=$4`, s.id, c.Fleet, s.state, s.generation, state, node, delay.Microseconds())
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err == nil && count != 1 {
		return api.ErrConflict
	}
	return err
}

func (p *Postgres) claimWorker(ctx context.Context, c PoolConfig, owner api.Scope, op string) (Worker, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Worker{}, err
	}
	defer tx.Rollback()
	if err := poolPolicy(ctx, tx, c, false); err != nil {
		return Worker{}, err
	}
	if _, err := lockReservation(ctx, tx, owner, "pool:"+c.Fleet, op); err != nil {
		return Worker{}, err
	}
	var w Worker
	var state string
	var live bool
	err = tx.QueryRowContext(ctx, `SELECT id,node_id,state,not_before>clock_timestamp() FROM computer_pool_slots
		WHERE fleet=$1 AND owner_tenant=$2 AND owner_user=$3 AND lease_key=$4 FOR UPDATE`, c.Fleet, owner.TenantID, owner.UserID, op).Scan(&w.ID, &w.NodeID, &state, &live)
	w.OperationID = op
	if err == nil {
		if state != leased || !live {
			return Worker{}, ErrReleased
		}
		w.Replayed = true
		return w, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Worker{}, err
	}
	err = tx.QueryRowContext(ctx, `SELECT s.id,s.node_id FROM computer_pool_slots s JOIN computer_nodes n ON n.node_id=s.node_id
		WHERE s.fleet=$1 AND s.state='ready' AND NOT n.draining AND n.last_heartbeat<=clock_timestamp()
		AND n.cpu_capacity-n.other_cpu>=n.reserved_cpu AND n.memory_capacity-n.other_memory>=n.reserved_memory AND n.disk_capacity-n.other_disk>=n.reserved_disk
		AND n.last_heartbeat>clock_timestamp()-$2::bigint*interval '1 microsecond'
		ORDER BY s.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED`, c.Fleet, p.cfg.HeartbeatTTL.Microseconds()).Scan(&w.ID, &w.NodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return Worker{}, ErrCapacity
	}
	if err != nil {
		return Worker{}, err
	}
	// Lock and recheck the winning node. A drain committed after the scan
	// must exclude new leases, while independent workspaces proceed normally.
	err = tx.QueryRowContext(ctx, `SELECT node_id FROM computer_nodes WHERE node_id=$1 AND NOT draining AND last_heartbeat<=clock_timestamp()
		AND cpu_capacity-other_cpu>=reserved_cpu AND memory_capacity-other_memory>=reserved_memory AND disk_capacity-other_disk>=reserved_disk
		AND last_heartbeat>clock_timestamp()-$2::bigint*interval '1 microsecond' FOR SHARE`, w.NodeID, p.cfg.HeartbeatTTL.Microseconds()).Scan(&w.NodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return Worker{}, ErrCapacity
	}
	if err != nil {
		return Worker{}, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE computer_pool_slots SET state='leased',owner_tenant=$2,owner_user=$3,lease_key=$4,
		not_before=clock_timestamp()+$5::bigint*interval '1 microsecond',changed_at=clock_timestamp() WHERE id=$1`, w.ID, owner.TenantID, owner.UserID, op, c.LeaseTTL.Microseconds())
	if err != nil {
		return Worker{}, err
	}
	return w, tx.Commit()
}

func (p *Postgres) retireWorker(ctx context.Context, c PoolConfig, owner api.Scope, op string, claimFor time.Duration) (poolSlot, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return poolSlot{}, err
	}
	defer tx.Rollback()
	if err := poolPolicy(ctx, tx, c, false); err != nil {
		return poolSlot{}, err
	}
	var s poolSlot
	err = tx.QueryRowContext(ctx, `SELECT id,node_id,state,generation FROM computer_pool_slots WHERE fleet=$1 AND owner_tenant=$2 AND owner_user=$3 AND lease_key=$4 FOR UPDATE`, c.Fleet, owner.TenantID, owner.UserID, op).Scan(&s.id, &s.node, &s.state, &s.generation)
	if errors.Is(err, sql.ErrNoRows) {
		return poolSlot{}, ErrNotFound
	}
	if err != nil {
		return poolSlot{}, err
	}
	if s.state == retiring || s.state == released {
		return poolSlot{}, tx.Commit()
	}
	if s.state != leased {
		return poolSlot{}, api.ErrConflict
	}
	s.generation++
	s.state = retiring
	_, err = tx.ExecContext(ctx, `UPDATE computer_pool_slots SET state='retiring',generation=$2,not_before=clock_timestamp()+$3::bigint*interval '1 microsecond',changed_at=clock_timestamp() WHERE id=$1`, s.id, s.generation, claimFor.Microseconds())
	if err != nil {
		return poolSlot{}, err
	}
	return s, tx.Commit()
}

func (p *Postgres) renewWorker(ctx context.Context, c PoolConfig, owner api.Scope, op, id string) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := poolPolicy(ctx, tx, c, false); err != nil {
		return err
	}
	var state string
	var live bool
	err = tx.QueryRowContext(ctx, `SELECT state,not_before>clock_timestamp() FROM computer_pool_slots
		WHERE fleet=$1 AND id=$2 AND owner_tenant=$3 AND owner_user=$4 AND lease_key=$5 FOR UPDATE`, c.Fleet, id, owner.TenantID, owner.UserID, op).Scan(&state, &live)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if state != leased || !live {
		return ErrReleased
	}
	res, err := tx.ExecContext(ctx, `UPDATE computer_pool_slots SET not_before=clock_timestamp()+$2::bigint*interval '1 microsecond',changed_at=clock_timestamp()
		WHERE id=$1 AND not_before>clock_timestamp()`, id, c.LeaseTTL.Microseconds())
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrReleased
	}
	return tx.Commit()
}

func (p *Postgres) ownerWorkers(ctx context.Context, c PoolConfig, o api.Scope) ([]string, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT lease_key FROM computer_pool_slots WHERE fleet=$1 AND owner_tenant=$2 AND owner_user=$3 AND state<>'released' ORDER BY id LIMIT 128`, c.Fleet, o.TenantID, o.UserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ops []string
	for rows.Next() {
		var op string
		if err := rows.Scan(&op); err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	return ops, rows.Err()
}
