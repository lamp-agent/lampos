package lifecycle

import (
	"encoding/json"
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
)

// Persist the old record shape in a database at the cluster migration, with no Phase 8
// fields or live carrier. Then let a second controller reopen its archive.
func TestPostgresPhase7ColdPlacementRestoresAfterUpgrade(t *testing.T) {
	a, replica := emptyPostgresReplicas(t)
	ctx := t.Context()
	migrateVersions(t, a.db, 0, 4)
	m, _, nodes, _ := testController(t, a)
	old := drivers.Spec{Owner: testOwner, SandboxID: wire.OwnerKey(testOwner), NodeID: "retired-node", Generation: 7, Fence: 12, Security: m.cfg.Security}
	nodes.files[old.InstanceID()] = "Phase 7 personal disk"
	ref, err := nodes.Backup(ctx, old)
	if err != nil {
		t.Fatal(err)
	}
	delete(nodes.files, old.InstanceID())
	at := time.Now().UTC().Truncate(time.Microsecond)
	legacy, err := json.Marshal(map[string]any{
		"owner": old.Owner, "sandbox_id": old.SandboxID, "tier": "COLD", "fence": old.Fence,
		"last_generation": old.Generation, "current": Instance{}, "target": Instance{},
		"security": old.Security, "snapshot": ref, "last_activity": at,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.db.ExecContext(ctx, `INSERT INTO computer_cluster_sandboxes
(sandbox_id,owner_tenant,owner_user,tier,last_activity,record) VALUES ($1,$2,$3,'COLD',$4,$5::jsonb)`,
		old.SandboxID, old.Owner.TenantID, old.Owner.UserID, at, string(legacy)); err != nil {
		t.Fatal(err)
	}
	migrateVersions(t, a.db, 4, latestMigration(t))
	var unchanged bool
	if err = replica.db.QueryRowContext(ctx, `SELECT record=$2::jsonb FROM computer_cluster_sandboxes WHERE sandbox_id=$1`, old.SandboxID, string(legacy)).Scan(&unchanged); err != nil || !unchanged {
		t.Fatal("migration rewrote old pointer", err)
	}
	next := *m
	next.cfg.Repository = replica
	cold, err := next.Get(ctx, testOwner)
	if err != nil || cold.Tier != Cold || cold.ActiveLeaseCount != 0 || cold.ArchiveEpoch != 0 || cold.Snapshot == nil || *cold.Snapshot != ref {
		t.Fatal(cold, err)
	}
	boot, err := next.Wake(ctx, testOwner)
	if err != nil || boot.Generation <= old.Generation || boot.DiskID() != old.DiskID() || boot.ArchiveID() != old.SandboxID ||
		nodes.files[boot.InstanceID()] != "Phase 7 personal disk" {
		t.Fatal(boot, err)
	}
}
