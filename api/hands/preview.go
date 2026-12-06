package hands

import (
	"context"
	"net/http"
	"strconv"

	"github.com/lamp-agent/lampos/api"
)

const PreviewScope = "computer:personal:preview"

// ValidPreviewPort excludes the personal computer's control listeners.
func ValidPreviewPort(port int) bool {
	return api.ValidPreviewPort(port)
}

type PreviewPortsRequest struct {
	Port int `json:"port"`
}

type PreviewPortsResult struct {
	SandboxID string `json:"sandbox_id"`
	Ports     []int  `json:"ports"`
}

func (c *Client) PreviewPorts(ctx context.Context, owner api.Scope, session string, port int) (PreviewPortsResult, error) {
	var out PreviewPortsResult
	if !ValidSessionID(session) || port != 0 && !ValidPreviewPort(port) {
		return out, api.ErrInvalid
	}
	err := c.callScoped(ctx, owner, session, "v1/hands/preview/ports", PreviewPortsRequest{port}, &out)
	return out, err
}

func (c *Client) PreviewEndpoint(ctx context.Context, owner api.Scope, session, sandbox string, port int) (string, http.Header, error) {
	if !ValidSessionID(session) || sandbox != OwnerKey(owner) || !ValidPreviewPort(port) {
		return "", nil, api.ErrForbidden
	}
	h, err := c.header(ctx, owner, session)
	if err != nil {
		return "", nil, err
	}
	u := c.base.JoinPath("v1/hands/preview", sandbox, strconv.Itoa(port))
	if u.Scheme == "https" {
		u.Scheme = "wss"
	} else {
		u.Scheme = "ws"
	}
	return u.String(), h, nil
}
