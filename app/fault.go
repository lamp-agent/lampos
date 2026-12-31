package app

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/pkg/fault"
)

// Published gateway machine codes the BFF exposes in addition to standard faults.
func gatewayFaultCode(code string) bool {
	switch code {
	case "agent_revision_changed", "app_revision_changed", "app_revision_required", "application_signer_unavailable",
		"artifact_download_busy", "artifact_publication_busy", "artifact_too_large", "artifact_type_mismatch",
		"authentication_required", "authorization_expired", "cache_fallback_limited", "call_registry_unavailable", "call_unavailable",
		"chaos_on_real_user_forbidden", "computer_unavailable", "conflict", "desktop_signing_unavailable", "draining",
		"eval_unavailable", "evolution_not_found", "evolution_operation_id_required", "evolution_unavailable", "file_not_found",
		"interop_origin_required", "invalid_application_credential", "invalid_call_mode", "invalid_call_ticket", "invalid_call_transport",
		"invalid_credential", "invalid_desktop_lease", "invalid_desktop_ticket", "invalid_origin", "invalid_service_identity",
		"lease_store_unavailable", "livekit_unavailable", "media_unavailable", "not_found", "object_storage_unavailable",
		"output_limit", "owner_check_unavailable", "passwordless_unavailable", "rate_limit_unavailable", "realtime_unavailable",
		"report_too_large", "run_canceled", "run_limit", "runtime_unavailable", "scheduler_unavailable", "session_unavailable",
		"signaling_unavailable", "signing_unavailable", "stream_authorization_lost", "stream_deadline_unavailable", "tenant_rate_limit",
		"timeline_runs_active", "trigger_body_too_large", "trigger_buffer_full", "trigger_not_found", "trigger_pending_events", "trigger_revision_changed",
		"trigger_revision_required", "unsupported_artifact_type", "unsupported_manifest", "websocket_required", "workbench_unavailable":
		return true
	}
	return false
}

func sanitizeGatewayFailure(resp *http.Response) error {
	// Canvas edit conflicts carry authorized document lines for the merge UI.
	// Re-encode only the typed conflict on its own route.
	if resp.StatusCode == http.StatusConflict && resp.Request.Method == http.MethodPut &&
		strings.HasPrefix(resp.Request.URL.Path, "/v1/agent-api/canvases/") {
		const limit = 32 << 10 // The gateway sends up to six 512-byte excerpts, JSON escaped.
		raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		_ = resp.Body.Close()
		var conflict canvas.Conflict
		if err == nil && len(raw) <= limit && json.Unmarshal(raw, &conflict) == nil && conflict.Code == "CONFLICT" &&
			conflict.CurrentRevision > 0 && conflict.StartLine > 0 && conflict.EndLine >= conflict.StartLine &&
			conflict.EndLine <= canvas.MaxLines && len(conflict.Lines) == conflict.EndLine-conflict.StartLine+1 {
			data, err := json.Marshal(conflict)
			if err != nil {
				return err
			}
			resp.Body = io.NopCloser(bytes.NewReader(data))
			resp.ContentLength = int64(len(data))
			resp.Trailer = nil
			resp.Header = http.Header{"Content-Type": {"application/json"}, "Cache-Control": {"no-store"}, "Content-Length": {strconv.Itoa(len(data))}}
			return nil
		}
		resp.Body = io.NopCloser(bytes.NewReader(raw))
	}
	return fault.RedactHTTPError(resp, gatewayFaultCode, "attachment_ids", "body", "level", "mode", "text")
}
