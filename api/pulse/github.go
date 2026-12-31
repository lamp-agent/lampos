package pulse

import (
	"encoding/hex"
	"strings"
)

// GitHubFailure is the complete projection available to a personal run.
// A workflow name, branch, URL, commit message or actor never enters it.
type GitHubFailure struct {
	Source   string `json:"source"`
	Workflow int64  `json:"workflow_id"`
	Number   int64  `json:"run_number"`
	Attempt  int64  `json:"run_attempt"`
}

// GitHubNotificationPrefix is the opaque receipt namespace reserved by the
// first fixed GitHub feed. Keep it for every fixed feed so older schedulers
// pin the revision and cannot pass a new notification to a model. The typed
// payload identifies the feed. Its prefix cannot establish provenance.
const GitHubNotificationPrefix = "github-ci-failure-v1-"

// GitHubFailurePrefix is the original name of the reserved namespace.
const GitHubFailurePrefix = GitHubNotificationPrefix

func (f GitHubFailure) Valid() bool {
	return f.Source == "github_workflow_failure" && f.Workflow > 0 && f.Number > 0 && f.Attempt > 0
}

// GitHubPullRequest contains all the information shared with the scheduler.
// Review requests are repository activity and imply no personal assignment.
type GitHubPullRequest struct {
	Source string `json:"source"`
	Number int64  `json:"number"`
	Action string `json:"action"`
}

func (p GitHubPullRequest) Valid() bool {
	if p.Source != "github_pull_request" || p.Number < 1 {
		return false
	}
	switch p.Action {
	case "opened", "reopened", "ready_for_review", "review_requested", "changes_requested":
		return true
	}
	return false
}

// IsGitHubFailureID retains the original wire check for older callers.
func IsGitHubFailureID(id string) bool { return IsGitHubNotificationID(id) }

func IsGitHubNotificationID(id string) bool {
	digest, ok := strings.CutPrefix(id, GitHubNotificationPrefix)
	if !ok || len(digest) != 64 || digest != strings.ToLower(digest) {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}
