package registry

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
)

// Use one statement for the session's version selection, current grant and
// proof that the requested revision was actually published. A superseded
// candidate can be ARCHIVED without ever having been the stable release.
func pgPlatformSnapshot(ctx context.Context, q queryRower, owner api.Scope, id, sid string, pin, expected int) (Snapshot, error) {
	var s Snapshot
	var active, chosen []byte
	err := q.QueryRowContext(ctx, `SELECT `+definitionColumns+`,to_jsonb(a),to_jsonb(v) `+definitionFrom+`
 JOIN agent_versions a ON a.agent_id=d.id AND a.version=d.latest_version AND a.lifecycle_state='ACTIVE' AND NOT a.rolled_back
 LEFT JOIN sessions sess ON $4<>'' AND sess.id=nullif($4,'')::uuid AND sess.agent_id=d.id AND sess.dot_id=(SELECT dt.id FROM dots dt WHERE dt.user_id=(`+ownerQuery+`))
 JOIN agent_versions v ON v.agent_id=d.id AND v.version=coalesce(nullif(sess.specialist_version,0),nullif($5::integer,0),d.latest_version) AND v.lifecycle_state IN ('ACTIVE','ARCHIVED') AND NOT v.rolled_back
 JOIN platform_agent_releases rel ON rel.agent_id=v.agent_id AND rel.version=v.version
 WHERE d.id=$3 AND d.visibility='PUBLIC_PLATFORM' AND d.owner_user_id IS NULL AND d.status='ACTIVE' AND ($4='' OR sess.id IS NOT NULL)`,
		registryTenant(owner), owner.UserID, id, sid, pin).Scan(append(definitionFields(&s.Definition), &active, &chosen)...)
	if err != nil {
		return Snapshot{}, registryPGError(err)
	}
	return projectPlatform(s, active, chosen, expected)
}
func projectPlatform(s Snapshot, active, chosen []byte, expected int) (Snapshot, error) {
	var a, v Version
	if err := json.Unmarshal(active, &a); err != nil {
		return Snapshot{}, err
	}
	if err := json.Unmarshal(chosen, &v); err != nil {
		return Snapshot{}, err
	}
	if expected > 0 && v.Version != expected {
		return Snapshot{}, api.ErrConflict
	}
	s.Definition.OwnerUserID = System
	s.Version = pinnedPlatformVersion(a, v)
	// SQL JSON encodings can change object key ordering and whitespace. Return the
	// same canonical schema bytes as the in-memory registry and trial importer.
	if err := normalizeContract(s.Version.DelegationContract); err != nil {
		return Snapshot{}, err
	}
	s.Binding = Binding{AgentID: s.Definition.ID}
	return s, nil
}

func nullableContract(v Version, encoded string) any {
	if v.DelegationContract == nil {
		return nil
	}
	return encoded
}

// The seed graph may point only to other deployed system specialists. Check it
// after all members have been installed in the transaction, regardless of order.
func checkSeedHandoffs(ctx context.Context, tx *sql.Tx, releases []Seed) error {
	for _, seed := range releases {
		for _, ref := range seed.Version.HandoffAgentIDs {
			id, pin, err := api.ParseAgentReference(ref)
			if err != nil {
				return err
			}
			q := `SELECT EXISTS(SELECT 1 FROM agent_definitions d WHERE d.id=$1 AND d.visibility IN ('SYSTEM','PUBLIC_PLATFORM') AND d.status='ACTIVE' AND d.archetype='TASK_SPECIALIST' AND ($2::int=0 OR EXISTS(SELECT 1 FROM platform_agent_releases rel JOIN agent_versions v ON v.agent_id=rel.agent_id AND v.version=rel.version WHERE rel.agent_id=d.id AND rel.version=$2 AND v.lifecycle_state IN ('ACTIVE','ARCHIVED') AND NOT v.rolled_back)))`
			var ok bool
			if err := tx.QueryRowContext(ctx, q, id, pin).Scan(&ok); err != nil {
				return err
			}
			if !ok {
				return ErrNotFound
			}
		}
	}
	return nil
}

// Compare an archived platform release under its definition lock. Even after a
// rollback, a binary that bundles the revoked release cannot republish it.
func checkPastRelease(ctx context.Context, tx *sql.Tx, seed Seed) (bool, error) {
	q := `SELECT to_jsonb(v) FROM agent_versions v JOIN platform_agent_releases r ON r.agent_id=v.agent_id AND r.version=v.version WHERE r.agent_id=$1 AND r.version=$2`
	var raw []byte
	err := tx.QueryRowContext(ctx, q, seed.Definition.ID, seed.Version.Version).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var v Version
	if err = json.Unmarshal(raw, &v); err != nil {
		return false, err
	}
	_, err = seedAdvances(seed.Version, v)
	return true, err
}
