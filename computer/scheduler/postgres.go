package scheduler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// Postgres is a scheduler replica. All replicas must point at the same primary.
type Postgres struct {
	db  *sql.DB
	cfg Config
}

func NewPostgres(db *sql.DB, cfg Config) (*Postgres, error) {
	if db == nil {
		return nil, api.ErrInvalid
	}
	cfg, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	return &Postgres{db: db, cfg: cfg}, nil
}

func (p *Postgres) Heartbeat(ctx context.Context, n Node) error {
	if err := n.validate(); err != nil {
		return err
	}
	res, err := p.db.ExecContext(ctx, `INSERT INTO computer_nodes
		(node_id,cpu_capacity,memory_capacity,disk_capacity,other_cpu,other_memory,other_disk,active_sandboxes,memory_pressure,last_heartbeat,data_region)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,clock_timestamp(),$10)
		ON CONFLICT (node_id) DO UPDATE SET
			cpu_capacity=excluded.cpu_capacity, memory_capacity=excluded.memory_capacity, disk_capacity=excluded.disk_capacity,
			other_cpu=excluded.other_cpu, other_memory=excluded.other_memory, other_disk=excluded.other_disk,
			active_sandboxes=excluded.active_sandboxes, memory_pressure=excluded.memory_pressure, last_heartbeat=clock_timestamp() WHERE computer_nodes.data_region=excluded.data_region`,
		n.ID, n.Capacity.CPUMillis, n.Capacity.MemoryBytes, n.Capacity.DiskBytes,
		n.OtherUsed.CPUMillis, n.OtherUsed.MemoryBytes, n.OtherUsed.DiskBytes, n.ActiveSandboxes, n.MemoryPressure, region(n.DataRegion))
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err == nil && count != 1 {
		return api.ErrConflict
	}
	return err
}

func (p *Postgres) SetDraining(ctx context.Context, id string, drain bool) error {
	if !validNodeID(id) {
		return api.ErrInvalid
	}
	result, err := p.db.ExecContext(ctx, "UPDATE computer_nodes SET draining=$2 WHERE node_id=$1", id, drain)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count == 0 {
		return ErrNotFound
	}
	return err
}

const selectNodes = `SELECT node_id,cpu_capacity,memory_capacity,disk_capacity,
	other_cpu,other_memory,other_disk,active_sandboxes,reserved_cpu,reserved_memory,reserved_disk,
	reservations,draining,last_heartbeat,memory_pressure,data_region FROM computer_nodes`

const healthyNode = `NOT draining AND last_heartbeat <= clock_timestamp()
	AND last_heartbeat > clock_timestamp() - $1::bigint * interval '1 microsecond'`

// Subtracting the reported load before comparing the requested resources
// avoids adding untrusted values near the capacity limit.
const admitsReservation = healthyNode + `
	AND cpu_capacity-other_cpu-reserved_cpu >= $2
	AND memory_capacity-other_memory-reserved_memory >= $3
	AND disk_capacity-other_disk-reserved_disk >= $4`

func nodeRows(rows *sql.Rows) ([]NodeStatus, error) {
	defer rows.Close()
	var nodes []NodeStatus
	for rows.Next() {
		var n NodeStatus
		if err := rows.Scan(&n.ID, &n.Capacity.CPUMillis, &n.Capacity.MemoryBytes, &n.Capacity.DiskBytes,
			&n.OtherUsed.CPUMillis, &n.OtherUsed.MemoryBytes, &n.OtherUsed.DiskBytes, &n.ActiveSandboxes,
			&n.Reserved.CPUMillis, &n.Reserved.MemoryBytes, &n.Reserved.DiskBytes,
			&n.Reservations, &n.Draining, &n.LastHeartbeat, &n.MemoryPressure, &n.DataRegion); err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
	return nodes, rows.Err()
}

func (p *Postgres) Nodes(ctx context.Context) ([]NodeStatus, error) {
	rows, err := p.db.QueryContext(ctx, selectNodes+" ORDER BY node_id")
	if err != nil {
		return nil, err
	}
	return nodeRows(rows)
}

func reservationOwnerKey(owner api.Scope) []byte {
	keyBytes, _ := json.Marshal([]string{owner.TenantID, owner.UserID})
	ownerHash := sha256.Sum256(keyBytes)
	return ownerHash[:]
}

// A per-request transaction lock covers the period before the receipt exists.
// An advisory-key collision only serializes unrelated calls. The full scoped
// primary key is always used when accessing a receipt.
func lockReservation(ctx context.Context, tx *sql.Tx, owner api.Scope, sandbox, operation string) ([]byte, error) {
	requestBytes, _ := json.Marshal([]string{"lamp.computer.reservation.v1", owner.TenantID, owner.UserID, sandbox, operation})
	lockHash := sha256.Sum256(requestBytes)
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", int64(binary.BigEndian.Uint64(lockHash[:8])))
	return reservationOwnerKey(owner), err
}

// CanResume reads the receipt and node in one database snapshot. The held
// reservation already pays for this workspace and needs no second charge.
func (p *Postgres) CanResume(ctx context.Context, owner api.Scope, sandbox, operation string) (bool, error) {
	if owner.Validate() != nil || !validID(sandbox) || !validID(operation) {
		return false, api.ErrInvalid
	}
	cell, err := p.ownerRegion(ctx, p.db, owner, "")
	if err != nil {
		return false, err
	}
	var ok, headroom bool
	ttl := (p.cfg.HeartbeatTTL - 1).Microseconds() + 1
	err = p.db.QueryRowContext(ctx, `SELECT `+healthyNode+` AND cpu_capacity-other_cpu>=reserved_cpu
  AND memory_capacity-other_memory>=reserved_memory AND disk_capacity-other_disk>=reserved_disk, `+speculativeHeadroom+`
  FROM computer_reservations r JOIN computer_nodes n USING(node_id)
  WHERE r.owner_key=$2 AND r.sandbox_id=$3 AND r.operation_id=$4 AND NOT r.released AND n.data_region=$5`,
		ttl, reservationOwnerKey(owner), sandbox, operation, cell).Scan(&ok, &headroom)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err == nil && speculative(ctx) && !headroom {
		return false, ErrCapacity
	}
	return ok, err
}

func getReservation(ctx context.Context, tx *sql.Tx, ownerHash []byte, key reservationKey) (reservation, error) {
	v := reservation{request: Request{Owner: key.owner, SandboxID: key.sandbox, OperationID: key.operation},
		placement: Placement{SandboxID: key.sandbox, OperationID: key.operation}}
	r := &v.request.Resources
	err := tx.QueryRowContext(ctx, `SELECT node_id,preferred_node,avoid_node,cpu,memory_bytes,disk_bytes,released,data_region
		FROM computer_reservations JOIN computer_nodes USING(node_id) WHERE owner_key=$1 AND sandbox_id=$2 AND operation_id=$3`, ownerHash, key.sandbox, key.operation).
		Scan(&v.placement.NodeID, &v.request.PreferredNode, &v.request.AvoidNode, &r.CPUMillis, &r.MemoryBytes, &r.DiskBytes, &v.released, &v.request.DataRegion)
	v.placement.Resources = *r
	return v, err
}

func (p *Postgres) Reserve(ctx context.Context, req Request) (Placement, error) {
	if err := req.validate(); err != nil {
		return Placement{}, err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Placement{}, err
	}
	defer tx.Rollback()
	key, err := lockReservation(ctx, tx, req.Owner, req.SandboxID, req.OperationID)
	if err != nil {
		return Placement{}, err
	}
	if req.poolSlot {
		req.DataRegion = region(req.DataRegion)
	} else {
		req.DataRegion, err = p.ownerRegion(ctx, tx, req.Owner, req.DataRegion)
	}
	if err != nil {
		return Placement{}, err
	}
	old, err := getReservation(ctx, tx, key, reservationKey{req.Owner, req.SandboxID, req.OperationID})
	if err == nil {
		old.request.poolSlot = req.poolSlot
		if old.request != req {
			return Placement{}, api.ErrConflict
		}
		if old.released {
			return Placement{}, ErrReleased
		}
		if speculative(ctx) {
			var ok bool
			if err := tx.QueryRowContext(ctx, "SELECT "+speculativeHeadroom+" FROM computer_nodes WHERE node_id=$1", old.placement.NodeID).Scan(&ok); err != nil {
				return Placement{}, err
			}
			if !ok {
				return Placement{}, ErrCapacity
			}
		}
		return old.placement, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Placement{}, err
	}
	node, err := p.allocate(ctx, tx, req)
	if err != nil {
		return Placement{}, err
	}
	pl := Placement{NodeID: node, SandboxID: req.SandboxID, OperationID: req.OperationID, Resources: req.Resources}
	_, err = tx.ExecContext(ctx, `INSERT INTO computer_reservations
		(owner_key,sandbox_id,operation_id,node_id,preferred_node,avoid_node,cpu,memory_bytes,disk_bytes)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, key, pl.SandboxID, pl.OperationID, pl.NodeID, req.PreferredNode, req.AvoidNode,
		pl.Resources.CPUMillis, pl.Resources.MemoryBytes, pl.Resources.DiskBytes)
	if err != nil {
		return Placement{}, err
	}
	if err := tx.Commit(); err != nil {
		return Placement{}, err
	}
	return pl, nil
}

func (p *Postgres) allocate(ctx context.Context, tx *sql.Tx, req Request) (string, error) {
	r := req.Resources
	ttl := (p.cfg.HeartbeatTTL - 1).Microseconds() + 1
	admission := admitsReservation
	if speculative(ctx) {
		admission += " AND " + speculativeHeadroom
	}
	charge := func(nodeID string) (string, error) {
		var id string
		err := tx.QueryRowContext(ctx, `UPDATE computer_nodes SET reserved_cpu=reserved_cpu+$2,
			reserved_memory=reserved_memory+$3,reserved_disk=reserved_disk+$4,reservations=reservations+1
			WHERE node_id=$5 AND data_region=$6 AND `+admission+" RETURNING node_id", ttl, r.CPUMillis, r.MemoryBytes, r.DiskBytes, nodeID, req.DataRegion).Scan(&id)
		return id, err
	}
	// Warm wakes already know the snapshot host. The primary-key lookup only
	// touches that host and applies the same hard admission conditions.
	if req.PreferredNode != "" {
		id, err := charge(req.PreferredNode)
		if !errors.Is(err, sql.ErrNoRows) {
			return id, err
		}
	}
	// Rank a snapshot without taking locks on the fleet. Charge just the chosen
	// row with a conditional UPDATE. PostgreSQL checks its predicate again
	// after a concurrent heartbeat, drain or reservation releases the row lock.
	for {
		rows, err := tx.QueryContext(ctx, selectNodes+" WHERE data_region=$5 AND "+admission, ttl, r.CPUMillis, r.MemoryBytes, r.DiskBytes, req.DataRegion)
		if err != nil {
			return "", err
		}
		nodes, err := nodeRows(rows)
		if err != nil {
			return "", err
		}
		var now time.Time
		if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
			return "", err
		}
		best, err := choose(p.cfg, req, nodes, now)
		if err != nil {
			return "", err
		}
		id, err := charge(best.ID)
		if !errors.Is(err, sql.ErrNoRows) {
			return id, err
		}
	}
}

func (p *Postgres) Release(ctx context.Context, owner api.Scope, sandbox, operation string) error {
	if owner.Validate() != nil || !validID(sandbox) || !validID(operation) {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	key, err := lockReservation(ctx, tx, owner, sandbox, operation)
	if err != nil {
		return err
	}
	old, err := getReservation(ctx, tx, key, reservationKey{owner, sandbox, operation})
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil || old.released {
		return err
	}
	pl := old.placement
	if _, err = tx.ExecContext(ctx, `UPDATE computer_nodes SET reserved_cpu=reserved_cpu-$2,
		reserved_memory=reserved_memory-$3,reserved_disk=reserved_disk-$4,reservations=reservations-1
		WHERE node_id=$1`, pl.NodeID, pl.Resources.CPUMillis, pl.Resources.MemoryBytes, pl.Resources.DiskBytes); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE computer_reservations SET released=true
		WHERE owner_key=$1 AND sandbox_id=$2 AND operation_id=$3`, key, sandbox, operation); err != nil {
		return err
	}
	return tx.Commit()
}

// Region is authoritative on the owner row, never on a preference or the last
// host. A stale or contradictory request cannot override a provisioned region.
func (p *Postgres) ownerRegion(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, o api.Scope, requested string) (string, error) {
	tenant := sha256.Sum256([]byte(o.TenantID))
	var cell string
	var erasing bool
	err := q.QueryRowContext(ctx, `SELECT data_region, erasing FROM users WHERE tenant_id=$1 AND subject=$2 FOR SHARE`, tenant[:], o.UserID).Scan(&cell, &erasing)
	if errors.Is(err, sql.ErrNoRows) {
		return "", api.ErrForbidden
	}
	if err != nil {
		return "", err
	}
	if erasing || !api.ValidDataRegion(cell) || requested != "" && cell != requested {
		return "", api.ErrForbidden
	}
	return cell, nil
}
