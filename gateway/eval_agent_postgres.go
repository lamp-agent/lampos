package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// Targeted SQL trials each get a freshly migrated namespace. This
// preserves the original visibility and policy without modifying source rows,
// impersonating the source user, or making a private blueprint tenant-public.
func (e *EvalEnvironment) scratchAgent(ctx context.Context, owner api.Scope, s registry.Snapshot) (*sql.DB, error) {
	return e.scratchAgentSchema(ctx, owner, s, false)
}

func (e *EvalEnvironment) scratchAgentSchema(ctx context.Context, owner api.Scope, s registry.Snapshot, arena bool) (*sql.DB, error) {
	select {
	case e.scratchSlots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	slotTransferred := false
	defer func() {
		if !slotTransferred {
			<-e.scratchSlots
		}
	}()
	db, rescue, drop, err := agenteval.OpenEvalSchema(ctx, e.Trial.Options.CrashPostgresDSN, arena)
	if err != nil {
		return nil, err
	}
	// The crash evaluator needs a second runtime pool. A blueprint trial
	// only keeps its own data pool and the schema cleanup connection.
	if err = rescue.Close(); err != nil {
		return nil, errors.Join(err, drop())
	}
	db.SetMaxOpenConns(3)
	repo := store.NewPostgres(db)
	if _, _, err = repo.EnsureDot(ctx, owner); err != nil {
		return nil, errors.Join(err, drop())
	}
	if err = importEvalVersion(ctx, db, owner, s); err != nil {
		return nil, errors.Join(err, drop())
	}
	// The runner cancels the trial context after grading. Close also drains any
	// remaining schemas for direct callers without a trial-scoped deadline.
	clean := sync.OnceFunc(func() {
		defer func() { <-e.scratchSlots }()
		if err := drop(); err != nil {
			// Keep cleanup failures for the environment's final close.
			e.scratchMu.Lock()
			e.cleanupErr = errors.Join(e.cleanupErr, err)
			e.scratchMu.Unlock()
		}
		e.scratchMu.Lock()
		delete(e.scratch, db)
		e.scratchMu.Unlock()
	})
	e.scratchMu.Lock()
	if e.scratch == nil {
		e.scratch = make(map[*sql.DB]func())
	}
	e.scratch[db] = clean
	e.scratchMu.Unlock()
	slotTransferred = true
	context.AfterFunc(ctx, clean)
	return db, nil
}

// db belongs exclusively to the trial schema just created by agenteval.OpenEvalSchema.
func importEvalVersion(ctx context.Context, db *sql.DB, o api.Scope, s registry.Snapshot) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	def, v := s.Definition, s.Version
	if def.LatestVersion != v.Version {
		return api.ErrConflict
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	hash := sha256.Sum256([]byte(o.TenantID))
	_, err = tx.ExecContext(ctx, `INSERT INTO agent_definitions(id,owner_user_id,visibility,archetype,latest_version)
        VALUES ($1,CASE WHEN $2 IN ('SYSTEM','PUBLIC_PLATFORM') THEN NULL ELSE (SELECT id FROM users WHERE tenant_id=$5 AND subject=$6) END,$2,$3,$4)
        ON CONFLICT (id) DO NOTHING`, def.ID, def.Visibility, def.Archetype, v.Version, hash[:], o.UserID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO agent_versions SELECT (jsonb_populate_record(NULL::agent_versions,$1::jsonb || '{"lifecycle_state":"ACTIVE","rolled_back":false}'::jsonb)).*
        ON CONFLICT (agent_id,version) DO NOTHING`, string(raw))
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	imported, err := registry.NewPostgres(db).Get(ctx, o, def.ID, v.Version)
	if err != nil {
		return err
	}
	v.CreatedAt = imported.Version.CreatedAt
	if imported.Definition.Visibility != def.Visibility || imported.Definition.Archetype != def.Archetype || !sameTrialVersion(v, imported.Version) {
		return api.ErrConflict
	}
	return nil
}
