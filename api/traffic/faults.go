package traffic

// ValidFaultRule lists the bounded fault points a drill credential can grant.
func ValidFaultRule(rule string) bool {
	switch rule {
	case "llm.http_503", "llm.http_429", "llm.stream_stall", "llm.stream_drop",
		"storage.valkey_unavailable", "storage.artifact_latency", "sandbox.wake_fail",
		"bff.enricher_timeout", "runtime.abort_model_saved", "runtime.abort_tool_dispatch":
		return true
	}
	return false
}
