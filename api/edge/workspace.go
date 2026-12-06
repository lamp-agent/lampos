package edge

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const (
	List                      = "list"
	Read                      = "read"
	Write                     = "write"
	Delete                    = "delete"
	Exec                      = "exec"
	Preview                   = "preview"
	MaxReadBytes              = 256 << 10
	MaxWriteBytes             = 2 << 20
	MaxExecOutputBytes        = 256 << 10
	DefaultExecTimeoutSeconds = 30
	MaxExecTimeoutSeconds     = 300
	MaxEntries                = 256
)

type Request struct {
	Owner          api.Scope `json:"owner"`
	DeviceID       string    `json:"device_id"`
	MountID        string    `json:"mount_id"`
	SessionID      string    `json:"session_id"`
	RunID          string    `json:"run_id"`
	AgentID        string    `json:"agent_id"`
	AgentVersion   int       `json:"agent_version"`
	LeaseEpoch     uint64    `json:"lease_epoch"`
	ToolCallID     string    `json:"tool_call_id"`
	Operation      string    `json:"operation"`
	Path           string    `json:"path,omitempty"`
	Content        []byte    `json:"content,omitempty"`
	Argv           []string  `json:"argv,omitempty"`
	Cwd            string    `json:"cwd,omitempty"`
	TimeoutSeconds int       `json:"timeout_seconds,omitempty"`
	Port           int       `json:"port,omitempty"`
	ApprovalID     string    `json:"approval_id,omitempty"`
	Passport       string    `json:"passport,omitempty"`
}

type Entry struct {
	Name      string `json:"name"`
	Directory bool   `json:"directory"`
	Size      int64  `json:"size"`
}

type Response struct {
	Content    []byte              `json:"content,omitempty"`
	Entries    []Entry             `json:"entries,omitempty"`
	Truncated  bool                `json:"truncated"`
	Checkpoint *SnapshotCheckpoint `json:"checkpoint,omitempty"`
	Stdout     []byte              `json:"stdout,omitempty"`
	Stderr     []byte              `json:"stderr,omitempty"`
	ExitCode   int                 `json:"exit_code,omitempty"`
}

func ScopeFor(operation string) string {
	switch operation {
	case List, Read, Write, Delete, Exec, Preview:
		return "edge:workspace:" + operation
	}
	return ""
}

var bindingID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`)

func ValidBindingID(id string) bool { return bindingID.MatchString(id) }

// ValidMutationPath rejects control metadata regardless of the host filesystem's
// case sensitivity. Short DOS aliases and ignorable formatting characters must
// not provide alternate spellings of a protected entry on another platform.
func ValidMutationPath(p string) bool {
	if p == "." || !ValidPath(p) {
		return false
	}
	for component := range strings.SplitSeq(p, "/") {
		name := strings.ToLower(component)
		if strings.ContainsFunc(name, func(r rune) bool { return unicode.Is(unicode.Cf, r) || r == '\u034f' }) {
			return false
		}
		if i := strings.LastIndexByte(name, '~'); i >= 0 && i+1 < len(name) && name[i+1] >= '0' && name[i+1] <= '9' {
			return false
		}
		switch name {
		case ".git", ".lamp", ".lamp-state", ".lamp-edge", ".ssh", ".aws", ".azure", ".gnupg",
			".kube", ".docker", ".netrc", "_netrc", ".npmrc", ".pypirc", ".git-credentials",
			".gitconfig", ".env", "pairing.json", "credentials.json", "credentials.db",
			"application_default_credentials.json", "authorized_keys", "authorized_keys2",
			"id_rsa", "id_dsa", "id_ecdsa", "id_ed25519":
			return false
		}
		if strings.HasPrefix(name, ".env.") || strings.HasSuffix(name, ".key") || strings.HasSuffix(name, ".pem") ||
			strings.HasSuffix(name, ".pfx") || strings.HasSuffix(name, ".p12") {
			return false
		}
	}
	return true
}

func ValidCommand(argv []string, cwd string, timeoutSeconds int) bool {
	if len(argv) == 0 || len(argv) > 256 || argv[0] == "" ||
		(cwd != "." && !ValidMutationPath(cwd)) || timeoutSeconds < 0 || timeoutSeconds > MaxExecTimeoutSeconds {
		return false
	}
	remaining := 64 << 10
	for _, arg := range argv {
		if len(arg) >= remaining || !utf8.ValidString(arg) || strings.IndexByte(arg, 0) >= 0 {
			return false
		}
		remaining -= len(arg) + 1
	}
	return true
}

// ArgumentsDigest commits to a validated request's exact operation arguments.
// The caller, mount, lease and approval are bound separately in the passport.
func (r Request) ArgumentsDigest() string {
	var data []byte
	switch r.Operation {
	case Write:
		data = r.Content
	case Exec:
		data, _ = json.Marshal(struct {
			Argv           []string
			Cwd            string
			TimeoutSeconds int
		}{r.Argv, r.Cwd, r.TimeoutSeconds})
	case Preview:
		data, _ = json.Marshal(r.Port)
	default:
		// Read, list and delete have only the signed path.
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ValidPath applies the same portable filename rules on every device. A single
// dot denotes the mounted directory itself. Backslashes and alternate streams
// must never acquire host-dependent meaning after authorization.
func ValidPath(p string) bool {
	if len(p) > 1024 || !fs.ValidPath(p) || strings.Count(p, "/") >= 32 || strings.ContainsAny(p, `\:"*?<>|`) || strings.ContainsFunc(p, unicode.IsControl) {
		return false
	}
	if p == "." {
		return true
	}
	for name := range strings.SplitSeq(p, "/") {
		if len(name) > 255 || strings.HasSuffix(name, ".") || strings.HasSuffix(name, " ") {
			return false
		}
		base, _, _ := strings.Cut(name, ".")
		base = strings.ToUpper(strings.TrimRight(base, " "))
		switch base {
		case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$", "CLOCK$":
			return false
		}
		if strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT") {
			suffix := base[3:]
			if utf8.RuneCountInString(suffix) == 1 && strings.Contains("0123456789¹²³", suffix) {
				return false
			}
		}
	}
	return true
}

func (r Request) Validate() error {
	if r.Owner.Validate() != nil || !ValidBindingID(r.DeviceID) || !ValidBindingID(r.MountID) ||
		!ValidBindingID(r.SessionID) || !ValidBindingID(r.RunID) || !api.ValidAgentID(r.AgentID) ||
		r.AgentVersion <= 0 || r.LeaseEpoch == 0 || len(r.ToolCallID) == 0 || len(r.ToolCallID) > 256 ||
		!utf8.ValidString(r.ToolCallID) || strings.TrimSpace(r.ToolCallID) != r.ToolCallID || strings.ContainsFunc(r.ToolCallID, unicode.IsControl) ||
		ScopeFor(r.Operation) == "" {
		return api.ErrInvalid
	}
	if (r.Operation != Exec && (r.Argv != nil || r.Cwd != "" || r.TimeoutSeconds != 0 || r.ApprovalID != "")) ||
		(r.Operation != Write && r.Content != nil) || (r.Operation != Preview && r.Port != 0) {
		return api.ErrInvalid
	}
	switch r.Operation {
	case Read, List:
		if !ValidPath(r.Path) || (r.Operation == Read && r.Path == ".") {
			return api.ErrInvalid
		}
	case Write, Delete:
		if !ValidPath(r.Path) || len(r.Content) > MaxWriteBytes {
			return api.ErrInvalid
		}
		if !ValidMutationPath(r.Path) {
			return api.ErrForbidden
		}
	case Exec:
		if r.Path != "" || !ValidCommand(r.Argv, r.Cwd, r.TimeoutSeconds) || (r.ApprovalID != "" && !ValidBindingID(r.ApprovalID)) {
			return api.ErrInvalid
		}
	case Preview:
		if r.Path != "" || !api.ValidPreviewPort(r.Port) {
			return api.ErrInvalid
		}
	}
	return nil
}

// Validate verifies the shape and limits of the reply for the original operation.
func (r Response) Validate(operation string) error {
	if (operation != Exec && (r.Stdout != nil || r.Stderr != nil || r.ExitCode != 0)) ||
		(operation != List && r.Entries != nil) || (operation != Read && r.Content != nil) ||
		(operation != Write && operation != Delete && r.Checkpoint != nil) {
		return api.ErrInvalid
	}
	switch operation {
	case Write, Delete:
		cp := r.Checkpoint
		if !r.Truncated && cp != nil && ValidBindingID(cp.ID) && ValidCommandHash(cp.ManifestDigest) &&
			ValidBindingID(cp.SessionID) && ValidBindingID(cp.TargetID) && ValidBindingID(cp.RunID) &&
			cp.Kind == "PRE_MUTATION" && cp.TargetKind == "CLIENT_EDGE" {
			return nil
		}
	case Exec:
		if len(r.Stdout) <= MaxExecOutputBytes && len(r.Stderr) <= MaxExecOutputBytes {
			return nil
		}
	case Preview:
		if !r.Truncated {
			return nil
		}
	case Read:
		if len(r.Content) <= MaxReadBytes && len(r.Entries) == 0 {
			return nil
		}
	case List:
		if len(r.Content) != 0 || len(r.Entries) > MaxEntries {
			return api.ErrInvalid
		}
		for _, e := range r.Entries {
			if e.Size < 0 || e.Name == "." || strings.Contains(e.Name, "/") || !ValidPath(e.Name) {
				return api.ErrInvalid
			}
		}
		return nil
	}
	return api.ErrInvalid
}
