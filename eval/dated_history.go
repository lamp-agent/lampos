package eval

import "github.com/lamp-agent/lampos/api"

// DatedHistory carries the information available to the answering system.
// A session ID is opaque so upstream labeling conventions cannot identify evidence.
type DatedHistory struct {
	Question     string         `json:"question"`
	QuestionDate string         `json:"question_date"`
	Sessions     []DatedSession `json:"sessions"`
}

type DatedSession struct {
	ID       string           `json:"id"`
	Date     string           `json:"date"`
	Messages []HistoryMessage `json:"messages"`
}

type HistoryMessage struct {
	Role    api.Role `json:"role"`
	Content string   `json:"content"`
}
