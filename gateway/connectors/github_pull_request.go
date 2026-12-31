package connectors

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/scheduler/adapters"
)

// After HMAC and repository checks, bind the pull request to the base
// repository. A contributor's head repository can be an unrelated fork.
func (b githubIssueHook) pullRequest(body []byte) (pulse.Event, error) {
	var event struct {
		Action      string `json:"action"`
		Number      *int64 `json:"number"`
		PullRequest struct {
			ID        int64  `json:"id"`
			Number    int64  `json:"number"`
			UpdatedAt string `json:"updated_at"`
			Base      struct {
				Repo githubRepository `json:"repo"`
			} `json:"base"`
		} `json:"pull_request"`
		Review struct {
			ID    int64  `json:"id"`
			State string `json:"state"`
		} `json:"review"`
	}
	var empty pulse.Event
	if json.Unmarshal(body, &event) != nil {
		return empty, api.ErrInvalid
	}
	pr := event.PullRequest
	alert := pulse.GitHubPullRequest{Source: "github_pull_request", Number: pr.Number, Action: event.Action}
	var occurrence string
	switch b.cfg.Event {
	case "pull_request":
		switch event.Action {
		case "opened":
			// A pull request has exactly one initial opening.
		case "reopened", "ready_for_review", "review_requested":
			// These actions have no separate signed event ID. Group requests
			// at the same instant, without retaining a reviewer identity.
			at, err := time.Parse(time.RFC3339Nano, pr.UpdatedAt)
			if err != nil || at.Unix() <= 0 {
				return empty, api.ErrInvalid
			}
			occurrence = at.UTC().Format(time.RFC3339Nano)
		default:
			return empty, nil
		}
		if event.Number == nil {
			return empty, api.ErrInvalid
		}
	case "pull_request_review":
		if event.Action != "submitted" {
			return empty, nil
		}
		if event.Review.ID < 1 || event.Review.State == "" {
			return empty, api.ErrInvalid
		}
		if event.Review.State != "changes_requested" {
			return empty, nil
		}
		alert.Action = "changes_requested"
		occurrence = strconv.FormatInt(event.Review.ID, 10)
	default:
		return empty, api.ErrInvalid
	}
	if pr.ID < 1 || !alert.Valid() || event.Number != nil && *event.Number != pr.Number {
		return empty, api.ErrInvalid
	}
	if pr.Base.Repo.ID != b.cfg.RepositoryID || pr.Base.Repo.Owner.ID != b.cfg.RepositoryOwnerID {
		return empty, api.ErrForbidden
	}
	payload, err := json.Marshal(alert)
	if err != nil {
		return empty, err
	}
	// Domain separation inside the shared, version-compatible namespace.
	// No unsigned headers or mutable display fields contribute to the key.
	key := fmt.Sprintf("github-pr-v1:%d:%d:%d:%s:%s", b.cfg.RepositoryOwnerID, b.cfg.RepositoryID, pr.ID, alert.Action, occurrence)
	return pulse.Event{
		ExternalEventID: pulse.GitHubNotificationPrefix + sha256Hex([]byte(key)),
		TriggerRevision: b.cfg.TriggerRevision, Adapter: adapters.GitHubPullRequest, Payload: payload,
	}, nil
}
