package hands

import (
	"context"
	"net/http"
	"regexp"

	"github.com/lamp-agent/lampos/api"
)

const PurgeWorkspaceScope = "computer:personal:purge_workspace"
const ResetComputerScope = "computer:personal:reset"

type PurgeWorkspaceRequest struct {
	SessionID string `json:"session_id"`
}
type ResetComputerRequest struct {
	OperationID string `json:"operation_id"`
}

var maintenanceID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

func ValidMaintenanceID(id string) bool { return maintenanceID.MatchString(id) }

func (c *Client) PurgeWorkspace(ctx context.Context, owner api.Scope, sessionID string) error {
	if !ValidSessionID(sessionID) {
		return api.ErrInvalid
	}
	return c.callScoped(ctx, owner, sessionID, "/v1/hands/workspace/purge", PurgeWorkspaceRequest{sessionID}, &struct{}{})
}

func (c *Client) ResetComputer(ctx context.Context, owner api.Scope, operationID string) error {
	if !ValidMaintenanceID(operationID) {
		return api.ErrInvalid
	}
	return c.call(ctx, owner, "/v1/hands/computer/reset", ResetComputerRequest{operationID}, &struct{}{})
}

// EraseOwner is an internal scheduler operation. The receiving host accepts
// only short-lived scheduler workloads addressed to computerd.
func EraseOwner(ctx context.Context, client *http.Client, origin, workload string, owner api.Scope, operationID string) error {
	if !ValidMaintenanceID(operationID) || owner.Validate() != nil {
		return api.ErrInvalid
	}
	c, err := NewClient(origin, workload, client)
	if err != nil {
		return err
	}
	var ack struct {
		OperationID string `json:"operation_id"`
	}
	if err = c.call(ctx, owner, "/v1/hands/computer/erase", ResetComputerRequest{OperationID: operationID}, &ack); err != nil {
		return err
	}
	if ack.OperationID != operationID {
		return api.ErrConflict
	}
	return nil
}
