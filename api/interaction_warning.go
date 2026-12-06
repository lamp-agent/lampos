package api

import "encoding/json"

// InteractionWarning returns the server-authored warning for a scoped IFC
// approval. Ordinary approvals and user questions have no security banner.
func InteractionWarning(kind, interactionID, callID, reason string) (severity, warning string) {
	if kind == "hitl_required" && interactionID != "" && callID != "" && IsIFCReason(reason) {
		return "HIGH", IFCWarning
	}
	return "", ""
}

// SetInteractionWarning derives display metadata solely from a checkpointed
// approval. User text, tool arguments and provider-supplied labels are data.
func SetInteractionWarning(fields map[string]json.RawMessage) {
	delete(fields, "security_warning")
	delete(fields, "severity")
	var reason, kind, interactionID, callID string
	if json.Unmarshal(fields["risk_reason"], &reason) != nil ||
		json.Unmarshal(fields["kind"], &kind) != nil ||
		json.Unmarshal(fields["interaction_id"], &interactionID) != nil ||
		json.Unmarshal(fields["call_id"], &callID) != nil {
		return
	}
	if severity, warning := InteractionWarning(kind, interactionID, callID, reason); warning != "" {
		fields["severity"], _ = json.Marshal(severity)
		fields["security_warning"], _ = json.Marshal(warning)
	}
}
