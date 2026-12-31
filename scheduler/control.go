package scheduler

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/scheduler/adapters"
	"github.com/robfig/cron/v3"
	_ "time/tzdata"
)

type KeyResolver func(context.Context, pulse.Caller, string, string) ([]byte, error)
type Store struct {
	DB       *sql.DB
	Keys     KeyResolver
	Adapters *plugin.Registry
}

var _ pulse.Control = (*Store)(nil)
var uuidPattern = regexp.MustCompile("^[[:xdigit:]]{8}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{12}$")

func schedule(spec pulse.Spec) (cron.Schedule, error) {
	expr := spec.Cron
	if len(strings.Fields(expr)) != 5 || strings.HasPrefix(expr, "@") || strings.Contains(expr, "=") || spec.Timezone == "" || spec.Timezone == "Local" {
		return nil, api.ErrInvalid
	}
	if _, err := time.LoadLocation(spec.Timezone); err != nil {
		return nil, api.ErrInvalid
	}
	parsed, err := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow).Parse("CRON_TZ=" + spec.Timezone + " " + expr)
	if err != nil {
		return nil, api.ErrInvalid
	}
	return parsed, nil
}

func (s *Store) normalize(ctx context.Context, spec *pulse.Spec) error {
	if err := normalizeSnapshot(spec); err != nil {
		return err
	}
	if !uuidPattern.MatchString(spec.SessionID) || !api.ValidAgentID(spec.AgentID) || len(spec.Instruction) > 8192 || strings.TrimSpace(spec.Instruction) == "" || spec.OperationID != "" && !api.ValidExternalID(spec.OperationID) {
		return api.ErrInvalid
	}
	if spec.Kind != pulse.Cron && (spec.Cron != "" || spec.Timezone != "" || spec.MisfirePolicy != "" || spec.MaxCatchupSeconds != 0) || spec.Kind != pulse.OneShot && spec.FireAt != nil || spec.Kind != pulse.EventStream && (spec.CoalesceWindowMS != 0 || spec.MaxBatchSize != 0 || spec.HMACSecretRef != "") {
		return api.ErrInvalid
	}
	switch spec.ContextMode {
	case "", pulse.ContextIsolated:
		spec.ContextMode = ""
	case pulse.ContextSessionMemory:
		if spec.Kind != pulse.EventStream {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	switch spec.Kind {
	case pulse.Cron:
		if spec.Timezone == "" {
			spec.Timezone = "UTC"
		}
		if spec.MisfirePolicy == "" {
			spec.MisfirePolicy = pulse.FireOnceNow
		}
		if spec.MaxCatchupSeconds == 0 {
			spec.MaxCatchupSeconds = 3600
		}
		if (spec.MisfirePolicy != pulse.FireOnceNow && spec.MisfirePolicy != pulse.SkipMissed) || spec.MaxCatchupSeconds < 1 || spec.MaxCatchupSeconds > 2678400 {
			return api.ErrInvalid
		}
		r, err := s.registry()
		if err != nil {
			return err
		}
		spec.Cron, err = adapters.Expression(ctx, r, spec.Cron)
		if err != nil {
			return err
		}
		_, err = schedule(*spec)
		return err
	case pulse.OneShot:
		if spec.FireAt == nil {
			return api.ErrInvalid
		}
		t := spec.FireAt.UTC().Truncate(time.Microsecond)
		spec.FireAt = &t
	case pulse.EventStream:
		if spec.CoalesceWindowMS == 0 {
			spec.CoalesceWindowMS = 30000
		}
		if spec.MaxBatchSize == 0 {
			spec.MaxBatchSize = 10
		}
		if spec.CoalesceWindowMS < 1 || spec.CoalesceWindowMS > 86400000 || spec.MaxBatchSize < 1 || spec.MaxBatchSize > 32 || spec.HMACSecretRef != "" && !api.ValidExternalID(spec.HMACSecretRef) {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	return nil
}
func nextTime(spec pulse.Spec, now time.Time) (*time.Time, error) {
	switch spec.Kind {
	case pulse.Cron:
		c, err := schedule(spec)
		if err != nil {
			return nil, err
		}
		t := c.Next(now)
		if t.IsZero() {
			return nil, api.ErrInvalid
		}
		return &t, nil
	case pulse.OneShot:
		if !spec.FireAt.After(now) {
			return nil, api.ErrInvalid
		}
		return spec.FireAt, nil
	}
	return nil, nil
}
func principal(c pulse.Caller) (pulse.Caller, error) {
	if c.Owner.Validate() != nil {
		return c, api.ErrForbidden
	}
	if c.AnalysisOnly && (c.Fence != nil || !strings.HasPrefix(c.Owner.TenantID, "app.")) {
		return c, api.ErrForbidden
	}
	if !strings.HasPrefix(c.Owner.TenantID, "app.") {
		if (c.ActorID != "" && c.ActorID != c.Owner.UserID) || (c.ActorType != "" && c.ActorType != "HUMAN") {
			return c, api.ErrForbidden
		}
		c.ActorID = c.Owner.UserID
		c.ActorType = "HUMAN"
	}
	if !api.ValidExternalID(c.ActorID) || (c.ActorType != "HUMAN" && c.ActorType != "AGENT" && c.ActorType != "SYSTEM") {
		return c, api.ErrForbidden
	}
	return c, nil
}

// A caller's current binding, live application policy and room ownership must
// authorize both the scheduled admission and subsequent management requests.
// For managed apps the creator delegated exactly one Agent. The shared app
// user is not proof of participation. Match pgSessionParticipant against the
// visible local history of the DIRECT room, including retained segments.
// Ordinary subscriptions require no consent to enroll in evolution trials.
const sessionAuth = ` FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
 JOIN agent_definitions a ON a.id=s.agent_id JOIN user_agent_bindings b ON b.agent_id=a.id AND b.user_id=u.id
 LEFT JOIN users creator ON creator.id=a.owner_user_id
 LEFT JOIN tenant_apps ta ON ta.id=s.app_id
 WHERE s.id=$1 AND s.agent_id=$2 AND u.tenant_id=sha256(convert_to($3,'UTF8')) AND u.subject=$4
 AND NOT u.erasing AND s.status='ACTIVE' AND a.status='ACTIVE' AND b.enabled
 AND ((s.app_id IS NULL AND left($3,4)<>'app.') OR ($3='app.'||s.app_id AND ta.status='ACTIVE' AND ta.allowed_agent_ids ? s.agent_id))
 AND CASE WHEN ta.developer_managed THEN
   $6='HUMAN' AND s.topology='DIRECT' AND s.kind='TASK_SUBSESSION' AND s.external_session_key IS NOT NULL
   AND s.traffic_class='LIVE' AND u.traffic_class='LIVE' AND s.parent_session_id IS NULL
   AND s.forked_from_session_id IS NULL AND s.delegation_ceiling IS NULL
   AND lamp_business_agent_authorized(s.app_id,s.agent_id,a.owner_user_id)
   AND EXISTS (SELECT FROM session_events e WHERE e.session_id=s.id AND e.role='user'
      AND e.external_message_id IS NOT NULL AND e.participant->>'actor_id'=$5 AND e.participant->>'actor_type'=$6
      AND e.seq_no<=COALESCE(s.active_head_seq_no,s.last_seq_no)
      AND (e.seq_no>=s.tail_start_seq_no OR EXISTS (SELECT FROM session_event_segments v
         WHERE v.view_session_id=s.id AND v.source_session_id=s.id AND e.seq_no BETWEEN v.first_seq AND v.last_seq)))
 ELSE (a.visibility='SYSTEM' OR a.owner_user_id=u.id OR a.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id) END`

type triggerGrant struct {
	personalRoot bool
	managed      bool
	overrides    []byte
}

func (g triggerGrant) validate(spec pulse.Spec) error {
	if !g.managed {
		return nil
	}
	if spec.Kind != pulse.EventStream || spec.HMACSecretRef != "" || spec.Snapshot != nil ||
		(spec.ContextMode != "" && spec.ContextMode != pulse.ContextSessionMemory) {
		return api.ErrForbidden
	}
	if spec.OperationID == "" {
		return api.ErrInvalid
	}
	return nil
}

func authorize(ctx context.Context, tx *sql.Tx, c pulse.Caller, sid, agent string) (triggerGrant, error) {
	g, err := sessionGrant(ctx, tx, c, sid, agent)
	// Require a Gateway that understands managed triggers. The field is a
	// protocol fence, never a substitute for checking the persisted audience.
	if err == nil && c.AnalysisOnly != g.managed {
		return triggerGrant{}, api.ErrForbidden
	}
	return g, err
}

func sessionGrant(ctx context.Context, tx *sql.Tx, c pulse.Caller, sid, agent string) (triggerGrant, error) {
	var g triggerGrant
	var version int
	err := tx.QueryRowContext(ctx, `SELECT a.latest_version,coalesce(ta.developer_managed,false),
		s.app_id IS NULL AND s.parent_session_id IS NULL AND s.traffic_class='LIVE' AND u.traffic_class='LIVE'`+sessionAuth+" FOR SHARE OF s,b,a",
		sid, agent, c.Owner.TenantID, c.Owner.UserID, c.ActorID, c.ActorType).Scan(&version, &g.managed, &g.personalRoot)
	if errors.Is(err, sql.ErrNoRows) {
		return g, pulse.ErrNotFound
	}
	if err != nil {
		return g, err
	}
	if g.managed {
		if c.Fence != nil {
			return g, api.ErrForbidden
		}
		// The nullable sides of the outer joins above cannot be locked.
		// Serialize admission with application disable and creator erasure.
		var live bool
		err = tx.QueryRowContext(ctx, `SELECT true FROM tenant_apps t JOIN users creator ON creator.id=t.developer_user_id
			WHERE t.id=$1 AND t.developer_managed AND t.status='ACTIVE' AND NOT creator.erasing
			AND t.developer_agent_id=$2 FOR SHARE OF t,creator`, strings.TrimPrefix(c.Owner.TenantID, "app."), agent).Scan(&live)
		if errors.Is(err, sql.ErrNoRows) {
			return g, pulse.ErrNotFound
		}
		if err != nil {
			return g, err
		}
	}
	if c.Fence == nil {
		g.overrides = []byte("{}")
		return g, nil
	}
	f := c.Fence
	if f.SessionID != sid || f.AgentID != agent || f.AgentVersion != version || !uuidPattern.MatchString(f.RunID) {
		return g, api.ErrForbidden
	}
	err = tx.QueryRowContext(ctx, `SELECT run_overrides FROM agent_runs WHERE id=$1 AND session_id=$2 AND lease_epoch=$3 AND status='RUNNING' AND lease_expires_at>clock_timestamp()
 AND COALESCE(input->'participant'->>'actor_id',$4)=$5 AND COALESCE(input->'participant'->>'actor_type','HUMAN')=$6
 AND checkpoint->>'agent_version'=$7 FOR SHARE`, f.RunID, sid, f.Epoch, c.Owner.UserID, c.ActorID, c.ActorType, fmt.Sprint(version)).Scan(&g.overrides)
	if errors.Is(err, sql.ErrNoRows) {
		return g, api.ErrForbidden
	}
	return g, err
}

const columns = `id,session_id,agent_id,kind,instruction,cron,timezone,misfire_policy,max_catchup_seconds,fire_at,coalesce_window_ms,max_batch_size,hmac_secret_ref,coalesce(operation_id,''),status,revision,next_fire_at,created_at,updated_at,snapshot,coalesce(run_overrides->>'context_mode','')`

type scanner interface{ Scan(...any) error }

func scan(r scanner) (t pulse.Trigger, err error) {
	var snapshot []byte
	var contextMode string
	err = r.Scan(&t.ID, &t.SessionID, &t.AgentID, &t.Kind, &t.Instruction, &t.Cron, &t.Timezone, &t.MisfirePolicy, &t.MaxCatchupSeconds, &t.FireAt, &t.CoalesceWindowMS, &t.MaxBatchSize, &t.HMACSecretRef, &t.OperationID, &t.Status, &t.Revision, &t.NextFireAt, &t.CreatedAt, &t.UpdatedAt, &snapshot, &contextMode)
	if err == nil && snapshot != nil {
		err = json.Unmarshal(snapshot, &t.Snapshot)
		if err == nil && t.Kind == pulse.Cron && t.Status == "ACTIVE" && t.NextFireAt == nil {
			t.PauseReason = pulse.PauseConnectionUnavailable
		}
	}
	if err == nil && t.Kind == pulse.EventStream && contextMode == pulse.ContextSessionMemory {
		t.ContextMode = pulse.ContextSessionMemory
	}
	t.SignedEvents = t.HMACSecretRef != ""
	if errors.Is(err, sql.ErrNoRows) {
		err = pulse.ErrNotFound
	}
	return
}
func (s *Store) read(ctx context.Context, tx *sql.Tx, c pulse.Caller, id string, lock bool) (pulse.Trigger, triggerGrant, error) {
	var grant triggerGrant
	if !uuidPattern.MatchString(id) {
		return pulse.Trigger{}, grant, api.ErrInvalid
	}
	const scoped = "id=$1 AND tenant_id=$2 AND user_id=$3 AND actor_id=$4 AND actor_type=$5"
	args := []any{id, c.Owner.TenantID, c.Owner.UserID, c.ActorID, c.ActorType}
	query := "SELECT " + columns + " FROM triggers WHERE " + scoped
	if lock {
		// Runtime publishes a notice or calendar observation with the session
		// locked, then rechecks the trigger. Never hold a trigger while waiting
		// for that session. Do not trust the initial lookup for authorization:
		// pin the same session, reread the trigger and check the live grant.
		var sid string
		err := tx.QueryRowContext(ctx, `SELECT id FROM sessions WHERE id=(
			SELECT session_id FROM triggers WHERE `+scoped+`
		) FOR SHARE`, args...).Scan(&sid)
		if errors.Is(err, sql.ErrNoRows) {
			return pulse.Trigger{}, grant, pulse.ErrNotFound
		}
		if err != nil {
			return pulse.Trigger{}, grant, err
		}
		query += " AND session_id=$6 FOR UPDATE"
		args = append(args, sid)
	}
	t, err := scan(tx.QueryRowContext(ctx, query, args...))
	if c.Fence != nil && t.Snapshot != nil {
		return pulse.Trigger{}, grant, api.ErrForbidden
	}
	if err == nil {
		grant, err = authorize(ctx, tx, c, t.SessionID, t.AgentID)
	}
	if err == nil {
		err = grant.validate(t.Spec)
	}
	if err != nil {
		return pulse.Trigger{}, grant, err
	}
	return t, grant, nil
}
func (s *Store) getKey(ctx context.Context, c pulse.Caller, agent, ref string) ([]byte, error) {
	if ref == "" {
		return nil, nil
	}
	if s.Keys == nil {
		return nil, api.ErrForbidden
	}
	return s.Keys(ctx, c, agent, ref)
}
func (s *Store) Create(ctx context.Context, c pulse.Caller, spec pulse.Spec) (t pulse.Trigger, err error) {
	if c, err = principal(c); err != nil {
		return
	}
	if err = s.normalize(ctx, &spec); err != nil {
		return
	}
	if c.Fence != nil && (spec.Kind != pulse.OneShot || spec.OperationID == "") {
		return t, api.ErrForbidden
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	grant, err := authorize(ctx, tx, c, spec.SessionID, spec.AgentID)
	if err != nil {
		return
	}
	if err = grant.validate(spec); err != nil {
		return
	}
	if _, err = s.getKey(ctx, c, spec.AgentID, spec.HMACSecretRef); err != nil {
		return
	}
	snapshot, prepScope, err := bindSnapshot(ctx, tx, c, spec)
	if err != nil {
		return
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return
	}
	h := sha256.Sum256(encoded)
	var now time.Time
	if err = tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return
	}
	// A retry after a timer has fired still returns the immutable creation receipt.
	var prior string
	var hash []byte
	readReceipt := func() error {
		return tx.QueryRowContext(ctx, `SELECT id,creation_hash FROM triggers WHERE tenant_id=$1 AND user_id=$2 AND actor_id=$3 AND actor_type=$4 AND session_id=$5 AND agent_id=$6 AND operation_id=$7`, c.Owner.TenantID, c.Owner.UserID, c.ActorID, c.ActorType, spec.SessionID, spec.AgentID, spec.OperationID).Scan(&prior, &hash)
	}
	if spec.OperationID != "" {
		err = readReceipt()
		if err == nil {
			if !bytes.Equal(hash, h[:]) {
				return t, api.ErrConflict
			}
			t, _, err = s.read(ctx, tx, c, prior, false)
			return
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return
		}
	}
	// A recorded creation remains a receipt, not a new enrollment. Preserve
	// the existing owner, session and OAuth checks before allowing a retry.
	if err = checkCalendarEnrollment(ctx, tx, c, spec, prepScope); err != nil {
		return
	}
	next, err := nextTime(spec, now)
	if err != nil {
		return
	}
	runOverrides := string(grant.overrides)
	if spec.Kind == pulse.EventStream && spec.ContextMode == pulse.ContextSessionMemory {
		runOverrides = `{"context_mode":"SESSION_MEMORY"}`
	}
	parent, state := telemetry.Serialize(ctx)
	t, err = scan(tx.QueryRowContext(ctx, `INSERT INTO triggers(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,kind,instruction,cron,timezone,misfire_policy,max_catchup_seconds,fire_at,next_fire_at,coalesce_window_ms,max_batch_size,hmac_secret_ref,operation_id,creation_hash,run_overrides,trace_parent,trace_state,snapshot)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,NULLIF($18,''),$19,$20,$21,$22,$23) ON CONFLICT DO NOTHING RETURNING `+columns, c.Owner.TenantID, c.Owner.UserID, c.ActorID, c.ActorType, spec.SessionID, spec.AgentID, spec.Kind, spec.Instruction, spec.Cron, spec.Timezone, spec.MisfirePolicy, spec.MaxCatchupSeconds, spec.FireAt, next, spec.CoalesceWindowMS, spec.MaxBatchSize, spec.HMACSecretRef, spec.OperationID, h[:], runOverrides, parent, state, snapshot))
	if errors.Is(err, pulse.ErrNotFound) && spec.OperationID != "" {
		if err = readReceipt(); err != nil {
			return
		}
		if !bytes.Equal(hash, h[:]) {
			return t, api.ErrConflict
		}
		t, _, err = s.read(ctx, tx, c, prior, false)
	}
	if err == nil {
		err = tx.Commit()
	}
	return
}
func (s *Store) Get(ctx context.Context, c pulse.Caller, id string) (t pulse.Trigger, err error) {
	if c, err = principal(c); err != nil {
		return
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	t, _, err = s.read(ctx, tx, c, id, false)
	return
}
func (s *Store) List(ctx context.Context, c pulse.Caller, f pulse.Filter) (out []pulse.Trigger, err error) {
	if c, err = principal(c); err != nil {
		return
	}
	if c.AnalysisOnly && (f.SessionID == "" || f.AgentID == "" || f.Kind != pulse.EventStream) {
		return nil, api.ErrInvalid
	}
	if f.After != "" && !uuidPattern.MatchString(f.After) || f.SessionID != "" && !uuidPattern.MatchString(f.SessionID) || f.AgentID != "" && !api.ValidAgentID(f.AgentID) || f.Limit < 0 || f.Limit > 200 {
		return nil, api.ErrInvalid
	}
	if f.Limit == 0 {
		f.Limit = 50
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	if c.Fence != nil {
		if f.SessionID != c.Fence.SessionID || f.AgentID != c.Fence.AgentID || f.Kind != pulse.OneShot {
			return nil, api.ErrForbidden
		}
		if _, err = authorize(ctx, tx, c, f.SessionID, f.AgentID); err != nil {
			return
		}
	}
	exists := strings.NewReplacer("$1", "t.session_id", "$2", "t.agent_id", "$3", "t.tenant_id", "$4", "t.user_id",
		"$5", "t.actor_id", "$6", "t.actor_type").Replace(sessionAuth) + `
		AND coalesce(ta.developer_managed,false)=$10
		AND (NOT $10 OR (t.operation_id IS NOT NULL AND t.hmac_secret_ref='' AND t.snapshot IS NULL))`
	rows, err := tx.QueryContext(ctx, "SELECT "+columns+` FROM triggers t WHERE tenant_id=$1 AND user_id=$2 AND actor_id=$3 AND actor_type=$4 AND ($5='' OR session_id=NULLIF($5,'')::uuid) AND ($6='' OR agent_id=$6) AND ($7='' OR kind=$7) AND ($8='' OR id>NULLIF($8,'')::uuid) AND EXISTS(SELECT 1`+exists+") ORDER BY id LIMIT $9", c.Owner.TenantID, c.Owner.UserID, c.ActorID, c.ActorType, f.SessionID, f.AgentID, f.Kind, f.After, f.Limit, c.AnalysisOnly)
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		t, e := scan(rows)
		if e != nil {
			return nil, e
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
func (s *Store) Update(ctx context.Context, c pulse.Caller, id string, rev int64, spec pulse.Spec) (t pulse.Trigger, err error) {
	if c, err = principal(c); err != nil {
		return
	}
	if c.Fence != nil {
		return t, api.ErrForbidden
	}
	if err = s.normalize(ctx, &spec); err != nil {
		return
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	t, grant, err := s.read(ctx, tx, c, id, true)
	if err != nil {
		return
	}
	if grant.managed {
		return t, api.ErrForbidden
	}
	if t.Revision != rev {
		return t, pulse.ErrRevisionConflict
	}
	if t.Status != "ACTIVE" || spec.Kind != t.Kind || spec.AgentID != t.AgentID || spec.SessionID != t.SessionID || spec.OperationID != "" && spec.OperationID != t.OperationID {
		return t, api.ErrConflict
	}
	// A client that omitted the snapshot must not accidentally resume a
	// suspended read as an ordinary scheduled prompt with different tools.
	if t.PauseReason != "" && (spec.Snapshot == nil || spec.Snapshot.Kind != t.Snapshot.Kind) {
		return t, api.ErrConflict
	}
	snapshot, prepScope, err := bindSnapshot(ctx, tx, c, spec)
	if err != nil {
		return t, err
	}
	if err = checkCalendarEnrollment(ctx, tx, c, spec, prepScope); err != nil {
		return t, err
	}
	if t.Kind == pulse.EventStream {
		changed := spec.Instruction != t.Instruction || spec.HMACSecretRef != t.HMACSecretRef || spec.ContextMode != t.ContextMode
		// Ingest and fire hold the same trigger lock. Buffered messages
		// must never cross an instruction or producer trust boundary. A
		// fixed GitHub receipt also pins single-item delivery and its revision.
		var pending bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM trigger_event_buffer
			WHERE trigger_id=$1 AND consumed_at IS NULL AND ($2 OR external_event_id ~ $3))`, id, changed, "^"+pulse.GitHubNotificationPrefix+"[0-9a-f]{64}$").Scan(&pending); err != nil {
			return t, err
		}
		if pending {
			return t, pulse.ErrPendingEvents
		}
	}
	if _, err = s.getKey(ctx, c, t.AgentID, spec.HMACSecretRef); err != nil {
		return
	}
	var now time.Time
	if err = tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return
	}
	next, err := nextTime(spec, now)
	if err != nil {
		return
	}
	eventOverrides := "{}"
	if spec.Kind == pulse.EventStream && spec.ContextMode == pulse.ContextSessionMemory {
		eventOverrides = `{"context_mode":"SESSION_MEMORY"}`
	}
	parent, state := telemetry.Serialize(ctx)
	t, err = scan(tx.QueryRowContext(ctx, `UPDATE triggers SET revision=revision+1,updated_at=clock_timestamp(),instruction=$2,cron=$3,timezone=$4,misfire_policy=$5,max_catchup_seconds=$6,fire_at=$7,next_fire_at=$8,coalesce_window_ms=$9,max_batch_size=$10,hmac_secret_ref=$11,trace_parent=$12,trace_state=$13,snapshot=$14,run_overrides=CASE WHEN kind='EVENT_STREAM' THEN $15::jsonb ELSE run_overrides END WHERE id=$1 RETURNING `+columns, id, spec.Instruction, spec.Cron, spec.Timezone, spec.MisfirePolicy, spec.MaxCatchupSeconds, spec.FireAt, next, spec.CoalesceWindowMS, spec.MaxBatchSize, spec.HMACSecretRef, parent, state, snapshot, eventOverrides))
	if err == nil && spec.Kind == pulse.EventStream {
		err = refreshBatch(ctx, tx, t)
	}
	if err == nil {
		err = tx.Commit()
	}
	return
}
func (s *Store) Cancel(ctx context.Context, c pulse.Caller, id string, rev int64) (err error) {
	if c, err = principal(c); err != nil {
		return
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	t, _, err := s.read(ctx, tx, c, id, true)
	if err != nil {
		return
	}
	if c.Fence != nil && t.Kind != pulse.OneShot {
		return api.ErrForbidden
	}
	if t.Status == "CANCELED" && t.Revision == rev+1 {
		return nil
	}
	if t.Revision != rev {
		return pulse.ErrRevisionConflict
	}
	if t.Status != "ACTIVE" {
		return api.ErrConflict
	}
	if err := cancelTrigger(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit()
}

func cancelTrigger(ctx context.Context, tx *sql.Tx, id string) error {
	_, err := tx.ExecContext(ctx, `UPDATE triggers SET status='CANCELED',revision=revision+1,next_fire_at=NULL,updated_at=clock_timestamp() WHERE id=$1`, id)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE trigger_event_buffer SET payload=NULL,consumed_at=clock_timestamp() WHERE trigger_id=$1 AND consumed_at IS NULL`, id)
	return err
}

// The managed endpoint has exactly three wire fields. A normal struct decode
// accepts aliases, duplicate fields and even an explicitly null adapter.
func validateManagedEvent(body []byte, sig string, ev pulse.Event) error {
	if sig != "" || ev.Adapter != "" {
		return api.ErrForbidden
	}
	if ev.TriggerRevision <= 0 || len(ev.Payload) == 0 || ev.Payload[0] != '{' {
		return api.ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(body))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return api.ErrInvalid
	}
	fields := map[string]bool{"external_event_id": true, "trigger_revision": true, "payload": true}
	for d.More() {
		key, err := d.Token()
		if key == "adapter" {
			return api.ErrForbidden
		}
		name, ok := key.(string)
		if err != nil || !ok || !fields[name] || d.Decode(new(json.RawMessage)) != nil {
			return api.ErrInvalid
		}
		delete(fields, name)
	}
	if len(fields) != 0 {
		return api.ErrInvalid
	}
	return nil
}

func (s *Store) Ingest(ctx context.Context, c pulse.Caller, id string, body []byte, sig string) (rc pulse.Receipt, err error) {
	if c, err = principal(c); err != nil {
		return
	}
	if c.Fence != nil {
		return rc, api.ErrForbidden
	}
	var ev pulse.Event
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if len(body) > 64<<10 || d.Decode(&ev) != nil || d.Decode(new(any)) != io.EOF || !api.ValidExternalID(ev.ExternalEventID) || len(ev.Payload) == 0 || len(ev.Adapter) > 192 {
		return rc, api.ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	t, grant, err := s.read(ctx, tx, c, id, true)
	if err != nil {
		return
	}
	if t.Kind != pulse.EventStream {
		return rc, api.ErrInvalid
	}
	if grant.managed {
		if err := validateManagedEvent(body, sig, ev); err != nil {
			return rc, err
		}
	}
	// Check under the same trigger lock as the event receipt. A signed
	// webhook admitted against old instructions must not cross an edit.
	if ev.TriggerRevision < 0 {
		return rc, api.ErrInvalid
	}
	if ev.TriggerRevision != 0 && ev.TriggerRevision != t.Revision {
		return rc, pulse.ErrRevisionConflict
	}
	if t.SignedEvents {
		key, e := s.getKey(ctx, c, t.AgentID, t.HMACSecretRef)
		if e != nil {
			return rc, e
		}
		mac := hmac.New(sha256.New, key)
		mac.Write(body)
		val, ok := strings.CutPrefix(sig, "sha256=")
		signed, e := hex.DecodeString(val)
		if !ok || e != nil || !hmac.Equal(signed, mac.Sum(nil)) {
			return rc, api.ErrForbidden
		}
	}
	// The reserved ID is meaningful only on a dedicated, signed personal
	// stream. Do not permit generic or extension payloads to opt into it.
	fixed := pulse.IsGitHubNotificationID(ev.ExternalEventID)
	workflow := ev.Adapter == adapters.GitHubFailure
	pullRequest := ev.Adapter == adapters.GitHubPullRequest
	if c.GitHubWorkflow != workflow || c.GitHubPullRequest != pullRequest || fixed != (workflow || pullRequest) {
		return rc, api.ErrForbidden
	}
	if fixed && (!grant.personalRoot || !t.SignedEvents || ev.TriggerRevision != t.Revision ||
		t.MaxBatchSize != 1 || t.ContextMode != "" || c.ActorType != "HUMAN" ||
		c.ActorID != c.Owner.UserID || strings.HasPrefix(c.Owner.TenantID, "app.")) {
		return rc, api.ErrForbidden
	}
	// Deduplicate the signed input and adapter selection, never a projection
	// that could change across installations. Retries do not rerun a plugin.
	if ev.Adapter == "" {
		ev.Adapter = adapters.Generic
	}
	hash := sha256.Sum256(append([]byte(ev.Adapter+"\x00"), ev.Payload...))
	rc.ExternalEventID = ev.ExternalEventID
	var prev []byte
	err = tx.QueryRowContext(ctx, "SELECT payload_hash FROM trigger_event_buffer WHERE trigger_id=$1 AND external_event_id=$2", id, ev.ExternalEventID).Scan(&prev)
	if err == nil {
		if !bytes.Equal(prev, hash[:]) {
			return rc, api.ErrConflict
		}
		rc.Duplicate = true
		return rc, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return
	}
	if t.Status != "ACTIVE" {
		return rc, api.ErrConflict
	}
	var n int
	err = tx.QueryRowContext(ctx, "SELECT count(*) FROM trigger_event_buffer WHERE trigger_id=$1 AND consumed_at IS NULL", id).Scan(&n)
	if err != nil {
		return
	}
	if n >= 2048 {
		return rc, pulse.ErrBufferFull
	}
	// Only the authenticated business server supplies managed events. Keep
	// this path independent of the deployment's plugin registry.
	if !grant.managed {
		ev.Payload, err = s.projectEvent(ctx, tx, c, t.AgentID, ev)
		if err != nil {
			return rc, err
		}
	}
	parent, state := telemetry.Serialize(ctx)
	_, err = tx.ExecContext(ctx, "INSERT INTO trigger_event_buffer(trigger_id,external_event_id,payload,payload_hash,trace_parent,trace_state) VALUES($1,$2,$3,$4,$5,$6)", id, ev.ExternalEventID, string(ev.Payload), hash[:], parent, state)
	if err == nil {
		err = refreshBatch(ctx, tx, t)
	}
	if err == nil {
		err = tx.Commit()
	}
	return
}
func refreshBatch(ctx context.Context, tx *sql.Tx, t pulse.Trigger) error {
	var first sql.NullTime
	var count int
	var now time.Time
	err := tx.QueryRowContext(ctx, `SELECT min(received_at),count(*),clock_timestamp() FROM
		(SELECT received_at FROM trigger_event_buffer WHERE trigger_id=$1 AND consumed_at IS NULL ORDER BY seq_no LIMIT $2) pending`, t.ID, t.MaxBatchSize).Scan(&first, &count, &now)
	if err != nil {
		return err
	}
	due := EventBatchDeadline(first.Time, now, count, t.MaxBatchSize, time.Duration(t.CoalesceWindowMS)*time.Millisecond)
	_, err = tx.ExecContext(ctx, "UPDATE triggers SET next_fire_at=$2 WHERE id=$1", t.ID, due)
	return err
}

// EventBatchDeadline uses the first pending receipt and the scheduler's clock.
// A full batch fires immediately. Empty streams have no due time.
func EventBatchDeadline(first, now time.Time, pending, limit int, window time.Duration) *time.Time {
	if pending == 0 {
		return nil
	}
	if pending >= limit {
		return &now
	}
	due := first.Add(window)
	return &due
}
