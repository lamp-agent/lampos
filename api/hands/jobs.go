package hands

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
)

const (
	JobRunning     = "RUNNING"
	JobSucceeded   = "SUCCEEDED"
	JobFailed      = "FAILED"
	JobInterrupted = "INTERRUPTED"
	JobCanceled    = "CANCELED"
)

type StartJobRequest struct {
	SessionID   string          `json:"session_id"`
	OperationID string          `json:"idempotency_key"`
	Run         RunRequest      `json:"run,omitzero"`
	Desktop     *DesktopRequest `json:"desktop,omitempty"`
}

type GetJobRequest struct {
	SessionID string `json:"session_id"`
	JobID     string `json:"job_id"`
}

type JobReceipt struct {
	BrowserWorkflow bool                            `json:"browser_workflow,omitempty"`
	Trace           *browserflow.BrowserActionTrace `json:"trace,omitempty"`
	AgentID         string                          `json:"agent_id,omitempty"`
	AgentVersion    int                             `json:"agent_version,omitempty"`
	ID              string                          `json:"job_id"`
	Status          string                          `json:"status"`
	Lane            string                          `json:"lane"`
	Action          string                          `json:"action,omitempty"`
	Skill           string                          `json:"skill,omitempty"`
	Path            string                          `json:"path,omitempty"`
	SourceHash      string                          `json:"source_sha256,omitempty"`
	BundleDigest    string                          `json:"bundle_digest,omitempty"`
	CommandHash     string                          `json:"command_sha256,omitempty"`
	Inspection      bool                            `json:"inspection,omitempty"`
	Result          *Result                         `json:"result,omitempty"`
	Data            json.RawMessage                 `json:"data,omitempty"`
}

func fingerprint(payload []byte) string {
	h := sha256.Sum256(payload)
	return hex.EncodeToString(h[:])
}

// BundleScriptFingerprint identifies an immutable script and its sibling assets.
func BundleScriptFingerprint(digest, path string) string {
	return fingerprint([]byte("lamp-skill-bundle-v1\x00" + digest + "\x00" + path))
}

func CommandFingerprint(command, action string, args []string) string {
	input, _ := json.Marshal(struct {
		Command, Action string
		Args            []string `json:",omitempty"`
	}{command, action, args})
	return fingerprint(input)
}

func IsBrowserJob(action string) bool {
	switch action {
	case "navigate", "click", "type", "select", "press", "download", "hover", "scroll":
		return true
	}
	return false
}

func IsJobDesktopAction(action string) bool {
	return action == "exec" || action == "install" || IsDataDesktopJob(action)
}

// IsDataDesktopJob identifies durable desktop operations returning JSON data.
func IsDataDesktopJob(action string) bool {
	return IsBrowserJob(action) || action == DesktopInputAction
}

// ValidateTrace keeps guest evidence tied to the tool dispatch. A desktop
// without a recorder may still return ordinary browser data.
func (q DesktopRequest) ValidateTrace(t *browserflow.BrowserActionTrace) error {
	if t == nil {
		return nil
	}
	action := q.Action
	if action == "type" {
		action = "fill"
	}
	if !IsSemanticAction(q.Action) || t.Validate() != nil || !t.Success || t.Action != action || t.Ref != q.Ref || t.SessionID != q.SessionID ||
		t.TraceID != browserflow.TraceID(q.RunID, q.SessionID, q.AgentID, q.AgentVersion, q.OperationID) ||
		t.Action == "press" && t.Key != q.Text || t.ValueHash != "" && t.ValueHash != browserflow.HashValue(q.RunID, q.Text) ||
		q.RunID == "" || t.RunID != q.RunID || q.OperationID == "" || t.OperationID != q.OperationID {
		return api.ErrConflict
	}
	return nil
}

// DesktopJobFingerprint binds a command or browser action to its inputs.
func DesktopJobFingerprint(q DesktopRequest) string {
	if q.Action == DesktopInputAction {
		input, _ := q.MarshalDesktopGUI()
		return fingerprint(append([]byte("desktop_action\x00"), input...))
	}
	if !IsBrowserJob(q.Action) {
		return CommandFingerprint(q.Command, q.Action, q.Args)
	}
	legacy := []string{q.Action, q.URL, q.Selector, q.Text}
	if q.Ref == "" && q.X == nil && q.Y == nil && q.DeltaX == 0 && q.DeltaY == 0 {
		input, _ := json.Marshal(legacy)
		return fingerprint(input)
	}
	input, _ := json.Marshal([]any{legacy, q.Ref, q.X, q.Y, q.DeltaX, q.DeltaY})
	return fingerprint(input)
}

// DesktopJobOutput returns the same model-visible JSON as a synchronous call.
func DesktopJobOutput(job JobReceipt) (json.RawMessage, error) {
	if job.Status != JobSucceeded {
		return nil, api.ErrInvalid
	}
	if IsDataDesktopJob(job.Action) {
		if job.Result != nil || len(job.Data) == 0 || len(job.Data) > 2<<20 || !json.Valid(job.Data) {
			return nil, api.ErrInvalid
		}
		if job.Action == DesktopInputAction {
			q := DesktopRequest{Action: job.Action}
			if job.Trace != nil || q.ValidateDesktopGUIResult(job.Data) != nil {
				return nil, api.ErrInvalid
			}
		}
		return append(json.RawMessage(nil), job.Data...), nil
	}
	if job.Result == nil || job.Result.Workflow != nil || len(job.Data) != 0 || job.Trace != nil {
		return nil, api.ErrInvalid
	}
	return json.Marshal(job.Result)
}

func (c *Client) AttachOrStartJob(ctx context.Context, owner api.Scope, q StartJobRequest) (JobReceipt, error) {
	var receipt JobReceipt
	err := c.callScoped(ctx, owner, q.SessionID, "v1/hands/jobs/attach-or-start", q, &receipt)
	return receipt, err
}

func (c *Client) GetJob(ctx context.Context, owner api.Scope, q GetJobRequest) (JobReceipt, error) {
	var receipt JobReceipt
	err := c.callScoped(ctx, owner, q.SessionID, "v1/hands/jobs/get", q, &receipt)
	return receipt, err
}
