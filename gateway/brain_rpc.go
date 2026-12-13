package gateway

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	timeline "github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	delivery "github.com/lamp-agent/lampos/pkg/stream"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Internal wire version is independent of the consumer REST API. The edge creates
// scope from the authenticated principal. No client-provided headers are relayed.
const brainPrefix = "/internal/lamp/runtime/v1/"

type controlRequest struct {
	MutationID                  string `json:"mutation_id,omitempty"`
	ControlScope                string `json:"control_scope,omitempty"`
	Owner                       api.Scope
	ID, Cursor, Title, OriginID string
	After                       uint64
	Limit                       int
	Spawn                       engine.SpawnRequest
}
type controlReply struct {
	Dot     harness.Dot
	Session harness.Session
	Tasks   []harness.Session
	Events  []harness.SessionEvent
	Window  harness.Window
}
type brainClient struct {
	origin, token string
	authority     *identity.Authority
	client        *http.Client
}

func newBrainClient(origin, token string, authorities ...*identity.Authority) (*brainClient, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || strings.ContainsAny(origin, "?#") || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("invalid runtime RPC origin")
	}
	var authority *identity.Authority
	if len(authorities) > 0 {
		authority = authorities[0]
	}
	if authority == nil && len(token) < 32 {
		return nil, errors.New("set LAMP_RUNTIME_TOKEN to at least 32 bytes")
	}
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		DialContext:       (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2: true, MaxIdleConns: 100, MaxIdleConnsPerHost: 32,
		IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	client := &http.Client{Transport: telemetry.Transport(transport), CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return &brainClient{origin: strings.TrimRight(origin, "/"), token: token, client: client, authority: authority}, nil
}

// The runtime may attach bounded, typed recovery metadata. Internal messages,
// stack traces and unverified text are never reflected to an end user.
type brainFailure struct {
	Code              string         `json:"code"`
	Category          fault.Category `json:"category,omitempty"`
	Status            int            `json:"status,omitempty"`
	Field             string         `json:"field,omitempty"`
	RetryAfterSeconds int64          `json:"retry_after_seconds,omitempty"`
	TraceID           string         `json:"trace_id,omitempty"`
}

func runtimeFailure(err error) *brainFailure {
	f := publicFault(err)
	e := f.Envelope("")
	return &brainFailure{Code: e.Code, Category: e.Category, Status: f.HTTPStatus(), Field: e.Field, RetryAfterSeconds: e.RetryAfterSeconds, TraceID: e.TraceID}
}

func (e brainFailure) Error() string { return "runtime RPC failed" }

func (e brainFailure) Unwrap() error {
	var cause error
	switch e.Code {
	case "timeline_runs_active":
		return timeline.ErrActiveRuns
	case "invalid_request":
		cause = api.ErrInvalid
	case "forbidden":
		return api.ErrForbidden
	case "conflict":
		return api.ErrConflict
	case "not_found":
		return store.ErrNotFound
	case "run_limit":
		return engine.ErrStepLimit
	case "output_limit":
		return engine.ErrOutputLimit
	case "content_filtered":
		return engine.ErrContentFiltered
	case "cache_fallback_limited":
		return store.ErrFallbackLimited
	case "session_write_limited":
		return store.ErrSessionWriteCapacity
	case "quota_exceeded":
		cause = api.ErrQuotaExceeded
	case "internal_error":
		return fault.New(fault.InternalInvariant, nil).LinkedIncident(e.TraceID)
	default:
		return fault.ByCode(e.Code)
	}
	if e.Category == fault.ClientInvalid && cause == api.ErrInvalid {
		// Only our public turn schema can name a field across this trust boundary.
		field := ""
		switch e.Field {
		case "attachment_ids", "body", "text":
			field = e.Field
		}
		return fault.InvalidField(field, e.Status, cause)
	}
	if e.Category == fault.CapacityExhausted && cause == api.ErrQuotaExceeded && e.RetryAfterSeconds > 0 && e.RetryAfterSeconds <= int64((1<<63-1)/time.Second) {
		return fault.Limit(time.Duration(e.RetryAfterSeconds)*time.Second, cause)
	}
	return cause
}
func (b *brainClient) workloadToken() (string, error) {
	if b.authority != nil {
		return b.authority.MintWorkload(identity.Runtime)
	}
	return b.token, nil
}
func (b *brainClient) post(ctx context.Context, method string, in any) (io.ReadCloser, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.origin+brainPrefix+method, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	token, err := b.workloadToken()
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("runtime RPC transport: %w", err)
	}
	if resp.StatusCode != 200 {
		defer resp.Body.Close()
		var problem brainFailure
		if err = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&problem); err != nil || problem.Code == "" {
			return nil, errors.New("runtime returned invalid status")
		}
		problem.Status = resp.StatusCode
		return nil, problem
	}
	return resp.Body, nil
}
func (b *brainClient) control(ctx context.Context, method string, in controlRequest) (controlReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var out controlReply
	body, err := b.post(ctx, method, in)
	if err != nil {
		return out, err
	}
	defer body.Close()
	err = json.NewDecoder(io.LimitReader(body, 64<<20)).Decode(&out)
	return out, err
}

type controlStore interface {
	EnsureDot(context.Context, api.Scope) (harness.Dot, harness.Session, error)
	Get(context.Context, api.Scope, string) (harness.Session, error)
	RenameTask(context.Context, api.Scope, string, string) error
	ListTasks(context.Context, api.Scope, string, int) ([]harness.Session, error)
	History(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, error)
}

func (s *service) control() controlStore {
	if s.brain != nil && !s.roles.Harness {
		return s.brain
	}
	return s.repo
}
func (b *brainClient) EnsureDot(ctx context.Context, o api.Scope) (harness.Dot, harness.Session, error) {
	v, e := b.control(ctx, "Bootstrap", controlRequest{Owner: o})
	return v.Dot, v.Session, e
}
func (b *brainClient) Get(ctx context.Context, o api.Scope, id string) (harness.Session, error) {
	v, e := b.control(ctx, "GetSession", controlRequest{Owner: o, ID: id})
	return v.Session, e
}
func (s *service) createManualTask(ctx context.Context, owner api.Scope, title string) (harness.Session, error) {
	q := controlRequest{Owner: owner, ID: newUUID(), Title: title}
	if s.brain != nil && !s.roles.Harness {
		reply, err := s.brain.control(ctx, "CreateTask", q)
		return reply.Session, err
	}
	reply, err := s.applyControl(ctx, "CreateTask", q)
	return reply.Session, err
}

func (b *brainClient) RenameTask(ctx context.Context, o api.Scope, id, title string) error {
	_, e := b.control(ctx, "RenameTask", controlRequest{Owner: o, ID: id, Title: title})
	return e
}
func (b *brainClient) ListTasks(ctx context.Context, o api.Scope, cursor string, limit int) ([]harness.Session, error) {
	v, e := b.control(ctx, "ListTasks", controlRequest{Owner: o, Cursor: cursor, Limit: limit})
	return v.Tasks, e
}
func (b *brainClient) History(ctx context.Context, o api.Scope, id string, after uint64, limit int) ([]harness.SessionEvent, error) {
	v, e := b.control(ctx, "History", controlRequest{Owner: o, ID: id, After: after, Limit: limit})
	return v.Events, e
}
func (b *brainClient) spawn(ctx context.Context, p harness.Session, origin harness.SessionEvent, req engine.SpawnRequest) (harness.Session, error) {
	v, e := b.control(ctx, "Spawn", controlRequest{Owner: p.Owner, ID: p.ID, After: origin.Seq, OriginID: origin.ID, Spawn: req})
	if e != nil {
		return harness.Session{}, e
	}
	child := v.Session
	if child.ID == "" || child.Owner != p.Owner || child.DotID != p.DotID || child.Kind != harness.Task ||
		child.ParentSessionID != p.ID || child.SpawnedFromEventID != origin.ID ||
		req.TargetAgentID != "" && (child.AgentID != req.TargetAgentID || child.AgentVersion < 1) {
		return harness.Session{}, api.ErrForbidden
	}
	return child, nil
}

type remoteWindowStore struct {
	store.Repository
	brain *brainClient
}

func (s remoteWindowStore) Get(ctx context.Context, o api.Scope, id string) (harness.Session, error) {
	v, err := s.brain.Get(ctx, o, id)
	if err != nil {
		return harness.Session{}, err
	}
	if v.Owner != o || v.ID != id {
		return harness.Session{}, api.ErrForbidden
	}
	return v, nil
}

func (s remoteWindowStore) Recall(ctx context.Context, o api.Scope, id string) (harness.Window, error) {
	v, e := s.brain.control(ctx, "Recall", controlRequest{Owner: o, ID: id})
	if e != nil {
		return harness.Window{}, e
	}
	if summary := v.Window.Summary; summary != nil && (summary.Owner != o || summary.SessionID != id) {
		return harness.Window{}, api.ErrForbidden
	}
	for _, event := range v.Window.Events {
		if event.Owner != o || event.SessionID != id {
			return harness.Window{}, api.ErrForbidden
		}
	}
	return v.Window, nil
}
func (s *service) archive(ctx context.Context, o api.Scope, id string) error {
	if s.brain != nil && !s.roles.Harness {
		_, err := s.brain.control(ctx, "ArchiveTask", controlRequest{Owner: o, ID: id})
		return err
	}
	return s.admission.WithSessionWrite(ctx, o, id, func(locked context.Context) error {
		return s.repo.ArchiveTask(locked, o, id)
	})
}
func (s *service) applyControl(ctx context.Context, method string, q controlRequest) (out controlReply, err error) {
	if err = q.Owner.Validate(); err != nil {
		return
	}
	if err = s.guardOrgControl(ctx, q.Owner, method); err != nil {
		return
	}
	switch method {
	case "Bootstrap":
		out.Dot, out.Session, err = s.repo.EnsureDot(ctx, q.Owner)
	case "GetSession":
		out.Session, err = s.repo.Get(ctx, q.Owner, q.ID)
	case "BeginComputerMutation", "FinishComputerMutation":
		err = s.controlComputerMutation(ctx, method, q)
	case "ComputerSession":
		out.Session, err = s.computerControlSession(ctx, q)
	case "CreateTask":
		var d harness.Dot
		d, _, err = s.repo.EnsureDot(ctx, q.Owner)
		if err == nil {
			out.Session, err = harness.Manual(d, q.ID, harness.Task)
		}
		if err == nil {
			out.Session.Title = q.Title
			err = s.repo.CreateTask(ctx, out.Session)
		}
	case "RenameTask":
		err = s.repo.RenameTask(ctx, q.Owner, q.ID, q.Title)
	case "ArchiveTask":
		err = s.archive(ctx, q.Owner, q.ID)
	case "ListTasks":
		out.Tasks, err = s.repo.ListTasks(ctx, q.Owner, q.Cursor, q.Limit)
	case "History":
		out.Events, err = s.repo.History(ctx, q.Owner, q.ID, q.After, q.Limit)
	case "Recall":
		out.Window, err = s.repo.Recall(ctx, q.Owner, q.ID)
	case "Spawn":
		if q.After == 0 || q.OriginID == "" {
			return out, api.ErrInvalid
		}
		p, e := s.repo.Get(ctx, q.Owner, q.ID)
		if e != nil {
			return out, e
		}
		// This RPC accepts realtime/manual dispatch from the fixed primary.
		// Worker-to-worker delegation runs inside the lease-bound kernel.
		if p.Kind != harness.Primary || p.Owner != q.Owner || p.ID != q.ID {
			return out, api.ErrForbidden
		}
		origins, e := s.repo.History(ctx, q.Owner, q.ID, q.After-1, 1)
		if e != nil {
			return out, e
		}
		if len(origins) != 1 || origins[0].ID != q.OriginID || origins[0].Seq != q.After {
			return out, api.ErrForbidden
		}
		out.Session, err = s.kernel.Spawn(ctx, p, origins[0], q.Spawn)
	default:
		err = store.ErrNotFound
	}
	return
}
func (s *service) verifyBrainCaller(r *http.Request, callers ...string) bool {
	if s.runtimeAuthority == nil {
		return len(s.internalToken) >= 32 && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.internalToken)) == 1
	}
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	_, err := s.runtimeAuthority.VerifyWorkload(raw, callers...)
	return err == nil
}

func (s *service) mountBrain(mux *http.ServeMux) {
	if (s.runtimeAuthority == nil && len(s.internalToken) < 32) || !s.roles.Harness {
		return
	}
	if s.config.Storage.Driver == "memory" {
		mux.HandleFunc("GET "+brainPrefix+"CallWriter", s.rpcMemoryCallWriter)
	}
	mux.HandleFunc("POST "+brainPrefix+"{method}", func(w http.ResponseWriter, r *http.Request) {
		method := r.PathValue("method")
		if method == "PollMedia" {
			if s.runtimeAuthority == nil || !s.verifyBrainCaller(r, identity.Scheduler) {
				callProblem(w, 401, "invalid_service_identity")
				return
			}
			if s.kernel == nil {
				fail(w, errWorkbenchUnavailable)
				return
			}
			claimed, err := s.kernel.PollMedia(r.Context())
			if err != nil {
				fail(w, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]bool{"claimed": claimed})
			return
		}
		callers := []string{identity.Gateway}
		switch method {
		case "CheckLease":
			callers = []string{identity.Computerd}
		case "CallFixtureMedia":
			callers = []string{identity.Realtime}
		case "Prewarm", "GetSession", "Recall", "Spawn", "CallTaskStatus", "ReadAgentSpec", "CallMemory":
			callers = append(callers, identity.Realtime)
		}
		if !s.verifyBrainCaller(r, callers...) {
			callProblem(w, 401, "invalid_service_identity")
			return
		}
		if method == "CallFixtureMedia" && s.config.Storage.Driver == "memory" {
			s.rpcCallFixtureMedia(w, r)
			return
		}
		if method == "CallTaskStatus" {
			s.rpcCallTaskStatus(w, r)
			return
		}
		if method == "CallMemory" {
			s.rpcCallMemory(w, r)
			return
		}
		if method == "Memory" {
			s.rpcMemory(w, r)
			return
		}
		if method == "Timeline" {
			s.rpcTimeline(w, r)
			return
		}
		if method == "VerifyEdgeRead" {
			s.verifyEdgeRead(w, r)
			return
		}
		if method == "EdgeSnapshot" {
			s.localEdgeSnapshotRPC(w, r)
			return
		}
		if method == "CheckLease" {
			s.rpcCheckLease(w, r)
			return
		}
		if method == "ReadCallMedia" {
			s.rpcReadCallMedia(w, r)
			return
		}
		if method == "AgentResource" {
			s.rpcAgentResource(w, r)
			return
		}
		if method == "PublishArtifact" {
			s.rpcPublishArtifact(w, r)
			return
		}
		if method == "Auth" {
			s.rpcPhase4Auth(w, r)
			return
		}
		if method == "Organization" {
			s.rpcOrganization(w, r)
			return
		}
		if method == "MissionControl" {
			s.rpcMission(w, r)
			return
		}
		if method == "Prewarm" {
			s.rpcPrewarm(w, r)
			return
		}
		if method == "Erasure" {
			s.rpcErasure(w, r)
			return
		}
		if method == "Plugins" {
			s.rpcPlugins(w, r)
			return
		}
		if method == "Interop" {
			s.rpcInterop(w, r)
			return
		}
		if method == "Workbench" {
			s.rpcWorkbench(w, r)
			return
		}
		if method == "TenantAppPolicy" {
			s.rpcTenantApp(w, r)
			return
		}
		if method == "Agents" || method == "ReadAgentSpec" {
			s.rpcAgents(w, r)
			return
		}
		if method == "Eval" {
			s.rpcEval(w, r)
			return
		}
		if method == "RunTurn" {
			s.rpcTurn(w, r)
			return
		}
		var q controlRequest
		if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 256<<10), &q); err != nil {
			fail(w, api.ErrInvalid)
			return
		}
		reply, err := s.applyControl(r.Context(), r.PathValue("method"), q)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, 200, reply)
	})
}

type turnRPC struct {
	Owner     api.Scope
	SessionID string
	Input     turnInput
}
type turnFrame struct {
	Event   *engine.RuntimeEvent `json:"event,omitempty"`
	Failure *brainFailure        `json:"failure,omitempty"`
}

func (s *service) rpcTurn(w http.ResponseWriter, r *http.Request) {
	var q turnRPC
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 512<<10), &q); err != nil || q.Owner.Validate() != nil || q.SessionID == "" {
		fail(w, api.ErrInvalid)
		return
	}
	lease := s.streams.AdmitHTTP(w, q.Owner, admission.EventStream)
	if lease == nil {
		return
	}
	defer lease.Release()
	// Admission and pre-turn compaction may wait longer than the RPC transport's
	// response-header timeout. Open the internal stream before either begins.
	// The edge sets its public status when it receives an event or a failure.
	w.Header().Set("Content-Type", "application/x-ndjson")
	output := delivery.NewHTTPWriter(r.Context(), w, lease.QueueBytes)
	defer output.Close()
	// An empty first frame flushes the headers even during slow admission.
	if err := output.Offer(nil, false); err != nil {
		return
	}
	send := func(frame turnFrame, delta bool) error {
		data, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		return output.Offer(append(data, '\n'), delta)
	}
	emit := func(e engine.RuntimeEvent) error {
		return send(turnFrame{Event: &e}, e.Type == "text.delta")
	}
	if err := s.executeTurn(r.Context(), q.Owner, q.SessionID, q.Input, emit); err != nil {
		_ = send(turnFrame{Failure: runtimeFailure(err)}, false)
	}
}
func (b *brainClient) turn(ctx context.Context, q turnRPC, emit func(engine.RuntimeEvent) error) error {
	body, err := b.post(ctx, "RunTurn", q)
	if err != nil {
		return err
	}
	defer body.Close()
	lines := bufio.NewScanner(body)
	lines.Buffer(make([]byte, 65536), 16<<20)
	for lines.Scan() {
		var f turnFrame
		if err = json.Unmarshal(lines.Bytes(), &f); err != nil {
			return err
		}
		if f.Failure != nil {
			return *f.Failure
		}
		if f.Event == nil || f.Event.SessionID != q.SessionID || !publicTurnEventType(f.Event.Type) || f.Event.Fault != nil {
			return errors.New("invalid runtime event")
		}
		if err = emit(*f.Event); err != nil {
			return err
		}
		if f.Event.Type == "turn.completed" {
			return nil
		}
	}
	if err = lines.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}
