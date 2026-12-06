package hands

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// EvalComputer uses the desktop wire contract against a disposable, networkless
// evaluation workspace. Its action is also the source of the passport scope.
func (c *Client) EvalComputer(ctx context.Context, owner api.Scope, q DesktopRequest) (json.RawMessage, error) {
	var out json.RawMessage
	if name := q.EvalComputerTool(); name != "" {
		ctx = withEvalIntent(ctx, EvalToolScope(name), q.RunID, q.AgentID, q.AgentVersion)
		err := c.callScoped(ctx, owner, q.SessionID, "v1/hands/eval/computer", q, &out)
		return out, err
	}
	return nil, api.ErrForbidden
}

func (q DesktopRequest) EvalComputerTool() string {
	switch q.Action {
	case "desktop_snapshot", "desktop_action":
		return "computer_" + q.Action
	case "snapshot", "screenshot", "click", "type", "select", "press", "scroll", "hover", "extract":
		return "computer_browser_" + q.Action
	}
	return ""
}
