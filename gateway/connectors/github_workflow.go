package connectors

import (
	"encoding/json"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/scheduler/adapters"
)

type githubRepository struct {
	ID    int64 `json:"id"`
	Owner struct {
		ID int64 `json:"id"`
	} `json:"owner"`
}

// Called only after raw-body HMAC and repository ownership verification.
// A delivery can include arbitrary fork data. Only the repository running
// the workflow determines the subscription, never head_repository or sender.
func (b githubIssueHook) workflowFailure(body []byte) (pulse.Event, error) {
	var event struct {
		Action   string `json:"action"`
		Workflow *struct {
			ID int64 `json:"id"`
		} `json:"workflow"`
		Run struct {
			ID         int64             `json:"id"`
			Workflow   int64             `json:"workflow_id"`
			Number     int64             `json:"run_number"`
			Attempt    int64             `json:"run_attempt"`
			Status     string            `json:"status"`
			Conclusion string            `json:"conclusion"`
			Repository *githubRepository `json:"repository"`
		} `json:"workflow_run"`
	}
	var empty pulse.Event
	if json.Unmarshal(body, &event) != nil {
		return empty, api.ErrInvalid
	}
	r := event.Run
	if event.Action != "completed" {
		return empty, nil
	}
	if r.ID < 1 || r.Workflow < 1 || r.Status != "completed" || r.Conclusion == "" || event.Workflow != nil && event.Workflow.ID != r.Workflow {
		return empty, api.ErrInvalid
	}
	if r.Repository != nil && (r.Repository.ID != b.cfg.RepositoryID || r.Repository.Owner.ID != b.cfg.RepositoryOwnerID) {
		return empty, api.ErrForbidden
	}
	if r.Workflow != b.cfg.WorkflowID || r.Conclusion != "failure" {
		return empty, nil
	}
	failure := pulse.GitHubFailure{Source: "github_workflow_failure", Workflow: r.Workflow, Number: r.Number, Attempt: r.Attempt}
	if !failure.Valid() {
		return empty, api.ErrInvalid
	}
	payload, err := json.Marshal(failure)
	if err != nil {
		return empty, err
	}
	// Reformatting JSON, changing a title or replacing an unsigned header
	// cannot generate another notification. A rerun has its own attempt.
	key := fmt.Sprintf("%d:%d:%d:%d:%d", b.cfg.RepositoryOwnerID, b.cfg.RepositoryID, r.Workflow, r.ID, r.Attempt)
	return pulse.Event{ExternalEventID: pulse.GitHubFailurePrefix + sha256Hex([]byte(key)), TriggerRevision: b.cfg.TriggerRevision, Adapter: adapters.GitHubFailure, Payload: payload}, nil
}
