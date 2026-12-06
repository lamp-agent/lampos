package hands

import (
	"bytes"
	"encoding/json"
	"path"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

// ScriptLanguage returns the guest interpreter selected by a script path.
func ScriptLanguage(p string) string {
	switch strings.ToLower(path.Ext(p)) {
	case ".py":
		return "python3"
	case ".js", ".cjs":
		return "node"
	case ".sh":
		return "sh"
	}
	return ""
}

// ValidateBundle checks the immutable script reference before serialization or execution.
func (q RunRequest) ValidateBundle() error {
	if !skillbundle.ValidDigest(q.BundleDigest) || !skillbundle.ValidName(q.Skill) ||
		!skillbundle.ValidPath(q.Path) || !strings.HasPrefix(q.Path, "scripts/") ||
		ScriptLanguage(q.Path) == "" || !skillbundle.ValidEnv(q.Env) {
		return api.ErrInvalid
	}
	if q.BrowserWorkflow {
		if q.Lane != PersonalLane || q.Path != browserflow.ScriptPath || len(q.Env) != 0 || len(q.Args) != 0 ||
			len(q.TargetDomains) == 0 || len(q.TargetDomains) > 64 || !bytes.HasPrefix(bytes.TrimSpace(q.Stdin), []byte("{")) || !json.Valid(q.Stdin) {
			return api.ErrInvalid
		}
		for _, domain := range q.TargetDomains {
			if !browserflow.ValidDomain(domain) {
				return api.ErrInvalid
			}
		}
	} else if len(q.TargetDomains) != 0 || q.RunID != "" || q.OperationID != "" {
		return api.ErrInvalid
	}
	switch q.Lane {
	case WorkerLane, PersonalLane:
		return nil
	default:
		return api.ErrInvalid
	}
}

type scriptDispatch RunRequest

func (q RunRequest) MarshalJSON() ([]byte, error) {
	if err := q.ValidateBundle(); err != nil {
		return nil, err
	}
	return json.Marshal(scriptDispatch(q))
}

func (q *RunRequest) UnmarshalJSON(data []byte) error {
	var dispatch scriptDispatch
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&dispatch); err != nil {
		return err
	}
	request := RunRequest(dispatch)
	if err := request.ValidateBundle(); err != nil {
		return err
	}
	*q = request
	return nil
}
