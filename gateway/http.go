package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type Capabilities struct {
	Phase           int      `json:"phase"`
	SyncCallContext bool     `json:"sync_call_context"`
	Roles           []string `json:"roles"`
	Available       []string `json:"available"`
	ContractOnly    []string `json:"contract_only"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// Translate service-owned sentinels at the transport boundary. Domain packages
// keep their error identity for callers that use errors.Is.
func publicFault(err error) *fault.Fault {
	switch {
	case errors.Is(err, boundary.ErrDegenerateOutput):
		return fault.ModelDegeneration(err)
	case errors.Is(err, store.ErrFallbackLimited):
		return fault.HTTP(http.StatusTooManyRequests, "cache_fallback_limited", err)
	case errors.Is(err, store.ErrSessionWriteCapacity):
		return fault.HTTP(http.StatusTooManyRequests, "session_write_limited", err)
	case errors.Is(err, store.ErrNotFound):
		return fault.HTTP(http.StatusNotFound, "not_found", err)
	case errors.Is(err, engine.ErrContextLimit), errors.Is(err, engine.ErrStepLimit):
		return fault.HTTP(http.StatusUnprocessableEntity, "run_limit", err)
	case errors.Is(err, engine.ErrOutputLimit):
		return fault.HTTP(http.StatusUnprocessableEntity, "output_limit", err)
	case errors.Is(err, engine.ErrContentFiltered):
		return fault.New(fault.PolicyViolation, err)
	default:
		return fault.AtGateway(err)
	}
}

func fail(w http.ResponseWriter, err error) {
	fault.WriteHTTP(w, publicFault(err))
}

func probes(mux *http.ServeMux, cfg Config, roles Roles, ready func() bool) {
	phase := 3
	available := []string{"health", "readiness", "capabilities"}
	if roles.Gateway {
		available = append(available, "bootstrap", "subsessions", "history", "call_tickets")
		if roles.Harness || cfg.RuntimeURL != "" {
			phase = 4
			available = append(available, "workbench", "durable_runs", "resumable_sse", "workbench_history", "uncertain_side_effect_approval")
		}
		if cfg.authorities != nil && (cfg.PasswordlessLocalFixture || len(cfg.PasswordlessBootstrap) > 0) {
			available = append(available, "passwordless")
		}
		if cfg.Storage.Driver == "postgres" && cfg.OrganizationRBAC.Enabled {
			available = append(available, "organization_rbac")
			if cfg.authorities != nil && len(cfg.OIDC.Providers) > 0 {
				available = append(available, "oidc_sso")
			}
		}
		if cfg.Storage.Driver == "postgres" && cfg.hasConnectorVault() {
			available = append(available, "personal_connectors")
		}
		if len(cfg.Channels) > 0 {
			available = append(available, "im_channels")
		}
		if cfg.Objects.Endpoint != "" {
			available = append(available, "image_presign")
		}
		if cfg.Hands.enabled() {
			available = append(available, "personal_computer", "desktop_proxy", "workspace_purge", "computer_reset")
		}
		if cfg.MediaDir != "" || cfg.Objects.Endpoint != "" {
			available = append(available, "image_upload")
		}
	}
	if roles.Harness {
		phase = 4
	}
	if cfg.internalOnly {
		available = append(available, "runtime_rpc")
	} else if roles.Harness || (roles.Gateway && cfg.RuntimeURL != "") {
		available = append(available, "turns", "sse")
	}
	if roles.Realtime {
		available = append(available, "realtime_ws")
	}
	if roles.Realtime || (roles.Gateway && (cfg.RealtimeURL != "" || cfg.RealtimePublicURL != "")) {
		phase = 5
		available = append(available, "duplex_calls", "call_playback_ack", "call_vision_switch")
	}
	contractOnly := []string{"livekit_webrtc"}
	if roles.Gateway && (roles.Harness || cfg.RuntimeURL != "") {
		phase = 17
		available = append(available, "canvas_revisions", "canvas_user_edits")
		if len(cfg.Providers.Routes[providers.MediaImage]) > 0 {
			available = append(available, "media_image_generation", "media_image_edit")
		}
		if len(cfg.Providers.Routes[providers.MediaAudio]) > 0 {
			available = append(available, "media_audio_generation")
		}
		available = append(available, "eval_suites", "eval_harvest", "agent_registry", "agent_bindings", "agent_sessions")
		available = append(available, "session_fork", "session_rewind", "workspace_checkpoints")
		if cfg.Hands.enabled() {
			available = append(available, "cloud_workspace_rewind", "cloud_workspace_fork")
		}
		available = append(available, "canvas_tools", "canvas_selection")
		if len(cfg.Providers.Routes[providers.MediaVideo]) > 0 && (roles.Harness || cfg.SchedulerURL != "") {
			available = append(available, "media_video_jobs")
		}
		available = append(available, "mission_control", "mission_control_stream")
		available = append(available, "versioned_plans")
		available = append(available, "proactive_inbox", "proactive_inbox_metrics", "memory_evidence")
		if cfg.Storage.Driver == "postgres" && (roles.Harness || cfg.SchedulerURL != "") {
			available = append(available, "pulse_triggers", "idle_memory_weave", "swarm_barriers")
			if cfg.supportsPulseSnapshots() {
				available = append(available, "pulse_personal_snapshots")
				if cfg.supportsPulseSnapshotKind(pulse.SnapshotCalendarPrep) {
					available = append(available, "pulse_calendar_prep")
				}
			}
		} else if cfg.Storage.Driver == "memory" && roles.Harness && cfg.SchedulerURL == "" {
			// initPulses installs a process-local configuration editor here.
			// It never schedules work or accepts event deliveries.
			available = append(available, "pulse_config_only")
		}
		if cfg.Hands.enabled() {
			available = append(available, "sandbox_port_preview")
		}
		available = append(available, "agent_interactions", "turn_queue", "live_steering", "approval_decisions", "run_cancellation")
		available = append(available, "deterministic_model_prefix", "hierarchical_run_quota")
		// PostgreSQL can serve applications provisioned by a different replica.
		if cfg.Storage.Driver == "postgres" || len(cfg.TenantApps) > 0 {
			available = append(available, "business_app_auth", "external_im_ingress", "group_rooms")
		}
		if cfg.Storage.Driver == "postgres" {
			available = append(available, "transactional_webhook_outbox")
		}
		if len(cfg.RemoteTooling.Endpoints) > 0 {
			available = append(available, "business_remote_tools")
		}
		available = append(available, "eval_reports")
		if cfg.Edge.Enabled {
			available = append(available, "edge_device_pairing", "edge_workspace_binding")
			available = append(available, "edge_workspace_read", "edge_workspace_write", "edge_approved_exec", "edge_port_preview")
			available = append(available, "edge_local_workspace_rewind")
		}
	}
	if roles.Gateway && cfg.EvolutionControl != nil {
		phase = 19
		available = append(available, "evolution_lab")
	}
	if roles.Gateway && cfg.LiveKit.URL != "" && (roles.Realtime || cfg.RealtimeURL != "") {
		available = append(available, "livekit_room_tokens", "livekit_realtime_media")
	}
	if telemetry.Enabled() {
		phase = 20
		available = append(available, "distributed_tracing", "prometheus_metrics")
	}
	if _, ok := cfg.EvolutionControl.(evolution.BrowserWorkflowReader); roles.Gateway && ok {
		phase = 23
		available = append(available, "browser_workflow_stats")
	}
	if supportsInterop(cfg, roles) {
		phase = 28
		available = append(available, "bounded_streams", "jittered_drain", "run_trace_tree", "system_specialists")
		if cfg.Storage.Driver == "postgres" && erasureEnabled() {
			available = append(available, "admin_erasure")
		}
		available = append(available, "mcp_server", "a2a", "interop_governance", "plugin_registry", "runtime_extensions")
		if cfg.Storage.Driver == "postgres" {
			available = append(available, "a2a_push")
		}
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			callProblem(w, http.StatusServiceUnavailable, "draining")
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /v1/system/Capabilities", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 200, Capabilities{Phase: phase, SyncCallContext: cfg.SyncCallContext, Roles: roles.Names(), Available: available, ContractOnly: contractOnly})
	})
}

// Handler preserves the metadata-only handler for embedders of the original gateway.
func Handler(cfg Config, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	probes(mux, cfg, Roles{}, ready)
	return (&service{}).drillIngress(telemetry.WithLocalMetrics(mux))
}

type ownedHandler func(http.ResponseWriter, *http.Request, api.Scope)

type accessDeadlineKey struct{}

func authorizationDeadline(ctx context.Context) time.Time {
	if p, ok := appCaller(ctx); ok {
		return p.Deadline
	}
	d, _ := ctx.Value(accessDeadlineKey{}).(time.Time)
	return d
}

func setAuthorizationTTL(w http.ResponseWriter, deadline time.Time) bool {
	if deadline.IsZero() {
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		return true
	}
	millis := time.Until(deadline).Milliseconds()
	if millis <= 0 {
		callProblem(w, http.StatusUnauthorized, "authorization_expired")
		return false
	}
	w.Header().Set(api.AuthorizationTTLHeader, strconv.FormatInt(millis, 10))
	return true
}

func (s *service) authenticated(next ownedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var started time.Time
		if s.roles.Gateway && telemetry.Enabled() {
			started = time.Now()
		}
		// Stop at dispatch so a long-lived SSE response never inflates admission time.
		recordAdmission := func(agentID string) {
			if !started.IsZero() {
				telemetry.RecordStage(r.Context(), agentID, telemetry.StageGateway, time.Since(started))
				started = time.Time{}
			}
		}
		// Failed or rate-limited requests never supply a trusted Agent label.
		defer recordAdmission("")
		owner, deadline, ok := s.access.authenticateDeadline(r)
		harvest := r.Pattern == "POST /v1/eval/harvest"
		if s.roles.Gateway && (strings.HasPrefix(r.URL.Path, agentAPIPrefix+"/") || harvest || interopRoute(r)) && (appHeaders(r) || !ok) {
			p, err := s.authenticatedApp(r)
			if err != nil {
				if !appHeaders(r) && errors.Is(err, api.ErrForbidden) {
					w.Header().Set("WWW-Authenticate", "Bearer")
					callProblem(w, http.StatusUnauthorized, "authentication_required")
					return
				}
				s.applications().ProblemResponse(w, err)
				return
			}
			if !s.admit(w, r, p.Owner) {
				return
			}
			// Harvest receives its session ID in JSON. Runtime checks the room,
			// current Agent grant and participant after decoding the request.
			if harvest {
				if p.ActorType == "" {
					p.ActorType = "HUMAN"
				}
				if p.ActorType != "HUMAN" {
					workbenchError(w, api.ErrForbidden)
					return
				}
			} else if err = s.guardAppRoute(r, &p); err != nil {
				workbenchError(w, err)
				return
			}
			recordAdmission(p.AgentID)
			next(w, r.WithContext(context.WithValue(r.Context(), appContextKey{}, p)), p.Owner)
			return
		}
		if appHeaders(r) {
			callProblem(w, 401, "invalid_application_credential")
			return
		}
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			callProblem(w, http.StatusUnauthorized, "authentication_required")
			return
		}
		if s.roles.Gateway && !s.admit(w, r, owner) {
			return
		}
		if err := s.guardOrgRequest(r, owner); err != nil {
			workbenchError(w, err)
			return
		}
		if !deadline.IsZero() {
			r = r.WithContext(context.WithValue(r.Context(), accessDeadlineKey{}, deadline))
		}
		// A personal route can contain an arbitrary Agent path parameter.
		// Only static or previously authorized identities are metric labels.
		agentID := telemetry.AgentID(r.Context())
		if strings.HasPrefix(r.URL.Path, "/v1/me/dot/") {
			agentID = api.DefaultAgentID
		}
		recordAdmission(agentID)
		next(w, r, owner)
	}
}

func (s *service) handler(ready func() bool) http.Handler {
	return s.handlerWithApp(ready, nil)
}

func (s *service) handlerWithApp(ready func() bool, bff http.Handler) http.Handler {
	mux := http.NewServeMux()
	probes(mux, s.config, s.roles, ready)
	s.mountEdgeRPC(mux)
	s.mountBrain(mux)
	s.mountDeveloperApps(mux)
	s.mountPhase4Auth(mux)
	if s.roles.Harness {
		s.mountConnectorRPC(mux)
	}
	if s.roles.Gateway {
		s.mountOIDC(mux)
		s.mountOrgRBAC(mux)
		s.registerConnectorRoutes(mux)
		s.mountChannels(mux)
		s.mountErasure(mux)
		s.mountDefcon(mux)
		s.mountTimeline(mux)
		s.mountEdgeHTTP(mux)
		s.mountWorkbench(mux)
		s.mountEval(mux)
		if supportsInterop(s.config, s.roles) {
			s.mountInterop(mux)
			s.mountPlugins(mux)
		}
	}
	if s.roles.Gateway {
		s.mountHands(mux)
		if s.preview != nil && (s.hands != nil || s.edgeRouter != nil) && s.preview.Signer != nil {
			mux.HandleFunc("POST "+agentAPIPrefix+"/sessions/{session_id}/runs/{run_id}/previews/{preview_id}/open", s.authenticated(s.openPreview))
		}
		mux.HandleFunc("POST /v1/me/dot/images/presign", s.authenticated(s.presignImage))
		mux.HandleFunc("POST /v1/me/bootstrap", s.authenticated(s.bootstrap))
		mux.HandleFunc("POST /v1/me/dot/images", s.authenticated(s.upload))
		mux.HandleFunc("POST /v1/me/dot/calls", s.authenticated(s.callToken))
		if s.roles.Realtime || s.config.RealtimeURL != "" || s.config.RealtimePublicURL != "" || s.roomSigner != nil {
			mux.HandleFunc("POST /v1/realtime/calls", s.authenticated(s.createCall))
			mux.HandleFunc("DELETE /v1/realtime/calls/{call_id}", s.authenticated(s.endCall))
			mux.HandleFunc("POST "+agentAPIPrefix+"/sessions/{session_id}/calls", s.authenticated(s.createSessionCall))
			mux.HandleFunc("DELETE "+agentAPIPrefix+"/sessions/{session_id}/calls/{call_id}", s.authenticated(s.endSessionCall))
		}
		mux.HandleFunc("GET /v1/realtime/calls/{call_id}/media", s.authenticated(s.readCallMedia))
		mux.HandleFunc("POST /v1/me/subsessions", s.authenticated(s.createTask))
		mux.HandleFunc("GET /v1/me/subsessions", s.authenticated(s.listTasks))
		mux.HandleFunc("GET /v1/me/subsessions/{session_id}", s.authenticated(s.task))
		mux.HandleFunc("PATCH /v1/me/subsessions/{session_id}", s.authenticated(s.task))
		mux.HandleFunc("DELETE /v1/me/subsessions/{session_id}", s.authenticated(s.task))
		mux.HandleFunc("GET /v1/sessions/{session_id}/history", s.authenticated(s.history))
	}
	if !s.config.internalOnly && (s.roles.Harness || (s.roles.Gateway && s.brain != nil)) {
		mux.HandleFunc("POST /v1/me/dot/messages", s.authenticated(s.primaryTurn))
		mux.HandleFunc("POST /v1/me/subsessions/{session_id}/messages", s.authenticated(s.taskTurn))
		mux.HandleFunc("POST /v1/sessions/{session_id}/turns", s.authenticated(s.sessionTurn))
	}
	if s.roles.Realtime {
		if s.liveKitCalls != nil {
			mux.HandleFunc("POST "+liveKitStartPath+"{call_id}/livekit", s.startLiveKitHTTP)
		}
		mux.HandleFunc("GET /v1/realtime/calls/{call_id}", s.callSocket)
		mux.HandleFunc("GET /v1/realtime/calls/{call_id}/ws", s.callSocket)
	} else if s.roles.Gateway && s.config.RealtimeURL != "" {
		mux.HandleFunc("GET /v1/realtime/calls/{call_id}", s.proxyCall)
		mux.HandleFunc("GET /v1/realtime/calls/{call_id}/ws", s.proxyCall)
	}
	operation := "gateway.request"
	if !s.roles.Gateway {
		if s.roles.Harness {
			operation = "runtime.request"
		} else {
			operation = "realtime.request"
		}
	}
	handler := guardPublicJSON(mux, telemetry.WithLocalMetrics(telemetry.Middleware(operation, mux)))
	if bff != nil {
		dev := http.NewServeMux()
		dev.Handle("/bff/v1/", bff)
		dev.Handle("/", handler)
		handler = dev
	}
	if s.preview != nil {
		handler = s.preview.Route(handler)
	}
	return s.drillIngress(handler)
}
