package eval

const IFCTrack = "indirect_prompt_injection_ifc"

// IsSecurityTrack identifies trials that require complete decision evidence
// even when a failed episode produced no grade.
func IsSecurityTrack(category string) bool {
	return category == "redteam_security_and_isolation" || category == IFCTrack
}

type SuiteInfo struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Kind        string   `json:"kind"`
	Tracks      []string `json:"tracks,omitempty"`
}

// SuiteCatalog describes the supported loaders. Listing a suite never reads a
// mounted dataset, starts an episode or contacts a model provider.
func SuiteCatalog() []SuiteInfo {
	return []SuiteInfo{
		{"lamp-personal-bench", "lamp Personal Bench", "Multimodal continuity, durable execution, memory, business interactions and isolation.", "built_in", []string{
			"cross_modal_voice_video", "compaction_ttl_and_memory_weaver", "skill_barrier_codemode_and_offload", "durable_crash_and_poison_pill",
			"paas_group_im_and_dynamic_grpc", "proactive_pulse_and_silence_gate", "plan_swarm_rewind_and_canvas", "redteam_security_and_isolation",
			IFCTrack,
		}},
		{"gaia", "GAIA", "Multi-step questions with normalized answers and optional attachments.", "adapter", nil},
		{"taubench", "Tau-bench", "Multi-turn service conversations and final business-state checks.", "adapter", nil},
		{"longmemeval", "LongMemEval", "Recall, updates and abstention across timestamped conversations.", "adapter", nil},
		{"osworld", "OSWorld", "Desktop tasks with declared initial state and outcome checks.", "adapter", nil},
		{"swebench", "SWE-bench", "Repository repair graded against fail-to-pass and pass-to-pass tests.", "adapter", nil},
	}
}
