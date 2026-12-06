package hands

import (
	"context"
	"encoding/json"
)

// The session data purge is durable even if the browser has already exited.
// The browser's tab bindings live in tmpfs and are discarded on shutdown.
func (d *Docker) closeSessionTab(ctx context.Context, r Resource, session string) {
	body, _ := json.Marshal(map[string]string{"session_id": session})
	_, _ = d.execute(ctx, r, body, 1024, "python3", "-I", "/opt/lamp/browser.py", "--close-session")
}
