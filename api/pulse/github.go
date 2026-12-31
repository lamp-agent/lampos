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

const GitHubFailurePrefix = "github-ci-failure-v1-"

func (f GitHubFailure) Valid() bool {
	return f.Source == "github_workflow_failure" && f.Workflow > 0 && f.Number > 0 && f.Attempt > 0
}

func IsGitHubFailureID(id string) bool {
	digest, ok := strings.CutPrefix(id, GitHubFailurePrefix)
	if !ok || len(digest) != 64 || digest != strings.ToLower(digest) {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}
