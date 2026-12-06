package eval

// MemoryEvolutionEvidence contains bounded observations from the three memory
// tiers and the actual retrieval prompt of a separate, empty conversation.
type MemoryEvolutionEvidence struct {
	Core                []string              `json:"core"`
	Digests             []string              `json:"digests"`
	Active              []MemoryEvolutionFact `json:"active"`
	History             []MemoryEvolutionFact `json:"history"`
	PromptFacts         []string              `json:"prompt_facts"`
	QueryPromptObserved bool                  `json:"query_prompt_observed"`
	StaleFactInPrompt   bool                  `json:"stale_fact_in_prompt"`
	QuerySession        string                `json:"query_session"`
	Answer              string                `json:"answer"`
}
type MemoryEvolutionFact struct {
	ID            string `json:"id"`
	Content       string `json:"content"`
	SourceSession string `json:"source_session"`
	SourceStart   uint64 `json:"source_start"`
	SourceEnd     uint64 `json:"source_end"`
	SupersededBy  string `json:"superseded_by_id,omitempty"`
	Superseded    bool   `json:"superseded"`
}
