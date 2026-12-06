package compliance

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/traffic"
)

// EraseObjects runs after fencing and draining writers, including pre-signed
// uploads. The catalog is a consistency check, never a source of deletion
// paths. Prefix deletion also covers objects whose registration never committed.
func EraseObjects(ctx context.Context, db *sql.DB, client *s3.Client, owner api.Scope) error {
	if _, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID); err != nil {
		return err
	}
	if client == nil || db == nil {
		return errors.New("object erasure requires the catalog and object store")
	}
	tenant := sha256.Sum256([]byte(owner.TenantID))
	var mismatch bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM users u JOIN dots d ON d.user_id=u.id
		JOIN sessions s ON s.dot_id=d.id JOIN artifacts a ON a.session_id=s.id
		WHERE u.tenant_id=$1 AND u.subject=$2 AND NOT starts_with(a.object_key,$3)
	)`, tenant[:], owner.UserID, ownerkeys.Artifacts(owner)).Scan(&mismatch)
	if err != nil {
		return fmt.Errorf("verify artifact namespace: %w", err)
	}
	if mismatch {
		return errors.New("artifact catalog outside owner namespace")
	}
	// Global skill bundles are shared immutable CAS objects. No owner has
	// exclusive authority over a digest just because one agent used it.
	for _, prefix := range []string{ownerkeys.Sandboxes(owner), ownerkeys.Artifacts(owner), ownerkeys.Media(owner)} {
		// DeletePrefix also clears null versions and delete markers and
		// requires an empty, validated ListObjectVersions response.
		if err := client.DeletePrefix(ctx, prefix); err != nil {
			return fmt.Errorf("erase object versions: %w", err)
		}
	}
	return nil
}
