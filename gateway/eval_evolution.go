package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
)

// VerifyArenaIsolation checks PostgreSQL itself so different host aliases,
// credentials or search paths cannot make the same database appear isolated.
func (e *EvalEnvironment) VerifyArenaIsolation(ctx context.Context, primary *sql.DB) error {
	if e.db == nil {
		return nil // Hermetic trials use only isolated in-memory repositories.
	}
	e.arenaDBVerified = false
	if primary == nil {
		return api.ErrInvalid
	}
	if err := verifySeparateArenaDatabase(ctx, primary, e.db); err != nil {
		return err
	}
	// Release the probe transactions before the sweep needs a connection.
	if err := reapArenaSchemas(ctx, e.db); err != nil {
		return err
	}
	e.arenaDBVerified = true
	return nil
}

func verifySeparateArenaDatabase(ctx context.Context, primary, arena *sql.DB) error {
	if primary == arena {
		return errors.New("arena PostgreSQL must be a separate database from the campaign primary")
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	key := int64(binary.BigEndian.Uint64(nonce[:]))
	// Transaction-scoped locks are private to a database and release on
	// rollback or disconnect, including with transaction-pooling proxies.
	available := func(db *sql.DB) (*sql.Tx, bool, error) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return nil, false, err
		}
		var ok bool
		err = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock($1::bigint)", key).Scan(&ok)
		if err != nil {
			tx.Rollback()
			return nil, false, err
		}
		return tx, ok, nil
	}
	source, ok, err := available(primary)
	if err != nil {
		return err
	}
	defer source.Rollback()
	if !ok {
		return errors.New("cannot verify arena database isolation")
	}
	scratch, ok, err := available(arena)
	if err != nil {
		return err
	}
	defer scratch.Rollback()
	if !ok {
		return errors.New("arena PostgreSQL must be a separate database from the campaign primary")
	}
	return nil
}

// ArenaDrivers binds the immutable revision returned by the campaign's fenced
// store to an isolated evaluation copy. It does not publish or install that
// revision in the source user's registry.
func (e *EvalEnvironment) ArenaDrivers(catalog registry.Store, cas skills.BundlePublisher, managerPolicy func(context.Context, api.Scope, string) (evo.Policy, error)) func(context.Context, api.Scope, eval.AgentTarget, json.RawMessage) (eval.EpisodeDriver, error) {
	return func(ctx context.Context, owner api.Scope, target eval.AgentTarget, raw json.RawMessage) (eval.EpisodeDriver, error) {
		if e == nil || e.Native == nil || catalog == nil || cas == nil || managerPolicy == nil || owner.Validate() != nil || !target.Valid() || target.AgentID == "" || len(raw) > 2<<20 {
			return nil, api.ErrInvalid
		}
		authorize := func(ctx context.Context, revision int) (registry.Snapshot, error) {
			// Viewing or installing a published Agent does not grant management.
			p, err := managerPolicy(ctx, owner, target.AgentID)
			if err != nil {
				return registry.Snapshot{}, err
			}
			if !p.Enabled {
				return registry.Snapshot{}, api.ErrForbidden
			}
			source, err := catalog.Resolve(ctx, owner, target.AgentID, revision)
			if err != nil {
				return registry.Snapshot{}, err
			}
			d := source.Definition
			if api.IsSystemAgentID(target.AgentID) {
				if !evo.SpecialistAdmin(os.Getenv("LAMP_SPECIALIST_ADMINS"), owner) || d.Status != registry.Active || d.Visibility != registry.PublicPlatform || d.OwnerUserID != registry.System {
					return registry.Snapshot{}, api.ErrForbidden
				}
			} else if d.Status != registry.Active || (d.Visibility != registry.Private && d.Visibility != registry.Public) || d.OwnerUserID != owner.UserID {
				return registry.Snapshot{}, api.ErrForbidden
			}
			return source, nil
		}
		source, err := authorize(ctx, 0)
		if err != nil {
			return nil, err
		}
		var version registry.Version
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err = dec.Decode(&version); err != nil || dec.Decode(new(any)) != io.EOF || version.Version != target.AgentVersion || version.AgentID != target.AgentID {
			return nil, api.ErrInvalid
		}
		original := source.Version
		original.SpecialistBadge = nil
		version.SpecialistBadge = nil
		if target.AgentVersion < original.Version {
			return nil, api.ErrConflict
		}
		if target.AgentVersion > original.Version && !arenaWithinCeilings(original, version) {
			return nil, api.ErrUnauthorizedForAgent
		}
		if target.AgentVersion == original.Version {
			comparable := version
			comparable.CreatedAt = original.CreatedAt
			if !sameTrialVersion(original, comparable) {
				return nil, api.ErrConflict
			}
		}
		// The authorized definition and binding come from the live registry.
		// Only the arena's private registry sees the trial revision as active.
		source.Version = version
		source.Definition.LatestVersion = version.Version
		source.Binding.PrimarySessionID = ""
		mounted, err := skills.NewWithPackages(ctx, e.skillsDir, nil, cas, registry.BuiltinSkillPackages())
		if err != nil {
			return nil, err
		}
		if _, err = mounted.Pinned(ctx, version.MountedSkills, version.SandboxPolicy); err != nil {
			return nil, fmt.Errorf("resolve immutable arena skills: %w", err)
		}
		opts := e.Native.opts
		opts.agent = &source
		opts.agentSkills = mounted
		opts.arena = true
		opts.checkAgent = func(ctx context.Context) error {
			_, err := authorize(ctx, original.Version)
			return err
		}
		if e.db != nil {
			if !e.arenaDBVerified {
				return nil, errors.New("arena PostgreSQL isolation has not been verified")
			}
			opts.scratchAgent = func(ctx context.Context, o api.Scope, s registry.Snapshot) (*sql.DB, error) {
				return e.scratchAgentSchema(ctx, o, s, true)
			}
		}
		return &NativeEvalDriver{opts: opts}, nil
	}
}

// Compare the complete registered revisions, ignoring only fields that the
// bounded mutator may change. Keep tool addresses, schemas, grants and quota
// limits in the comparison even when a tool's description changes.
func arenaWithinCeilings(parent, candidate registry.Version) bool {
	if candidate.HarnessDefaults.MaxSteps != parent.HarnessDefaults.MaxSteps && (candidate.HarnessDefaults.MaxSteps < 1 || candidate.HarnessDefaults.MaxSteps > parent.HarnessDefaults.MaxSteps) {
		return false
	}
	if candidate.HarnessDefaults.MaxRecentTurns != parent.HarnessDefaults.MaxRecentTurns && (candidate.HarnessDefaults.MaxRecentTurns < 1 || candidate.HarnessDefaults.MaxRecentTurns > parent.HarnessDefaults.MaxRecentTurns) {
		return false
	}
	candidate.Version, candidate.CreatedAt = parent.Version, parent.CreatedAt
	candidate.SystemPrompt = parent.SystemPrompt
	candidate.HarnessDefaults.MaxSteps = parent.HarnessDefaults.MaxSteps
	candidate.HarnessDefaults.MaxRecentTurns = parent.HarnessDefaults.MaxRecentTurns
	if slices.Contains(parent.ToolPolicy.AllowedTools, "load_skills") || slices.Contains(parent.ToolPolicy.AlwaysLoadedTools, "load_skills") {
		candidate.MountedSkills = parent.MountedSkills
	}
	if len(candidate.RemoteTools) != len(parent.RemoteTools) {
		return false
	}
	candidate.RemoteTools = slices.Clone(candidate.RemoteTools)
	for i := range candidate.RemoteTools {
		candidate.RemoteTools[i].Description = parent.RemoteTools[i].Description
	}
	return sameTrialVersion(parent, candidate)
}

// PostgreSQL jsonb and in-memory releases may encode identical schema objects
// in different key orders. Keep all other blueprint fields and array order exact.
func sameTrialVersion(a, b registry.Version) bool {
	normalize := func(v registry.Version) (registry.Version, bool) {
		canonical := func(raw json.RawMessage) (json.RawMessage, bool) {
			if len(raw) == 0 {
				return raw, true
			}
			if !json.Valid(raw) {
				return nil, false
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			var value any
			if dec.Decode(&value) != nil {
				return nil, false
			}
			encoded, err := json.Marshal(value)
			return encoded, err == nil
		}
		if v.DelegationContract != nil {
			c := *v.DelegationContract
			var ok bool
			if c.InputSchema, ok = canonical(c.InputSchema); !ok {
				return v, false
			}
			if c.OutputSchema, ok = canonical(c.OutputSchema); !ok {
				return v, false
			}
			v.DelegationContract = &c
		}
		v.RemoteTools = slices.Clone(v.RemoteTools)
		for i := range v.RemoteTools {
			var ok bool
			if v.RemoteTools[i].ParametersSchema, ok = canonical(v.RemoteTools[i].ParametersSchema); !ok {
				return v, false
			}
		}
		return v, true
	}
	a, ok := normalize(a)
	if !ok {
		return false
	}
	b, ok = normalize(b)
	return ok && reflect.DeepEqual(a, b)
}

func (e *nativeEpisode) replayCapabilities() (tools, mounts []string) {
	tools = slices.Clone(replayTools)
	mounts = []string{}
	if e.opts.arena && e.opts.agent != nil {
		// Only documentation and references are readable; no computer or
		// skill-script execution handle is attached to a harvested trial.
		tools = append(tools, "load_skills")
		for _, skill := range e.opts.agent.Version.MountedSkills {
			mounts = append(mounts, skill.SkillName)
		}
	}
	return tools, mounts
}
