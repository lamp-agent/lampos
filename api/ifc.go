package api

const (
	IFCStrictHITL   = "STRICT_HITL"
	IFCCleanRoom    = "CLEAN_ROOM_VERIFY_THEN_HITL"
	IFCAuditOnly    = "AUDIT_ONLY"
	IFCEgressReason = "TAINTED_UNTRUSTED_EGRESS_EXFILTRATION_RISK"
	IFCIntentReason = "UNALIGNED_INJECTION_SUSPECTED"
	IFCWarning      = "[SECURITY WARNING: Action was NOT requested in your prompt and may originate from untrusted external content]"
)

func ValidIFCPolicy(mode string) bool {
	return mode == IFCStrictHITL || mode == IFCCleanRoom || mode == IFCAuditOnly
}

func IsIFCReason(reason string) bool {
	return reason == IFCEgressReason || reason == IFCIntentReason
}
