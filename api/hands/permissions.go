package hands

import (
	"path"
	"strings"

	"github.com/lamp-agent/lampos/api/skillbundle"
)

const SessionHeader = "X-Lamp-Session"

const ReleaseDesktopScope = "computer:personal:release_desktop"

// BrowserTool lists cloud browser operations available to a hybrid workspace.
func BrowserTool(name string) bool {
	action, ok := strings.CutPrefix(name, "computer_browser_")
	return ok && (IsSemanticAction(action) || action == "snapshot" || action == "screenshot")
}

// IsSemanticAction includes read-only extraction, which needs no asynchronous job.
func IsSemanticAction(action string) bool {
	return IsBrowserJob(action) || action == "extract"
}

// DesktopPermission maps an operation to its delegated capability. The bool
// identifies the lifecycle and viewing operations available to a signed-in user.
func DesktopPermission(action string) (scope string, userControl bool) {
	switch action {
	case "status":
		return "computer:personal:status", true
	case "start":
		return "computer:personal:wake", true
	case "pause", "stop":
		return "computer:personal:pause", true
	case "release":
		return ReleaseDesktopScope, true
	case "view", "takeover", "stream":
		return "computer:personal:desktop", true
	case DesktopSnapshotAction, DesktopInputAction:
		return DesktopGUIScope, false
	case "exec":
		return "computer:personal:exec", false
	case "install":
		return "computer:personal:install", false
	case "snapshot", "screenshot", "cdp":
		return "computer:personal:browser", false
	default:
		if IsSemanticAction(action) {
			return "computer:personal:browser", false
		}
		return "", false
	}
}

func ScriptPermission(lane string) string {
	switch lane {
	case WorkerLane:
		return "computer:ephemeral:exec"
	case PersonalLane:
		return "computer:personal:exec"
	default:
		return ""
	}
}

// SkillBundlePermission binds the exact archive to its skill name and explicit
// execution lane. A maximum-length skill name fits in the scope grammar.
func SkillBundlePermission(lane, skill, digest string) string {
	if (lane != WorkerLane && lane != PersonalLane) || !skillbundle.ValidName(skill) || !skillbundle.ValidDigest(digest) {
		return ""
	}
	return skillbundle.GrantPrefix + lane + ":" + skill + ":" + strings.TrimPrefix(digest, "sha256:")
}

// InspectionCommand is the exact executable subset granted by computer_terminal.
func InspectionCommand(q DesktopRequest) bool {
	if q.Action != "exec" {
		return false
	}
	switch q.Command {
	case "pwd", "whoami", "date":
		return len(q.Args) == 0
	case "ls":
		if len(q.Args) == 0 {
			return true
		}
		if len(q.Args) != 2 || q.Args[0] != "--" {
			return false
		}
		p := q.Args[1]
		return len(p) > 0 && len(p) <= 512 && path.Clean(p) == p && !path.IsAbs(p) && p != ".." && !strings.HasPrefix(p, "../") && !strings.ContainsAny(p, "\\\x00")
	}
	return false
}
