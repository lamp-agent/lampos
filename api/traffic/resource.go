package traffic

import "context"

// RequireLive protects a resource shared with real users, including personal
// workspace generations and physical device tunnels.
func RequireLive(ctx context.Context, tenant, user string) error {
	c, err := ForRequest(ctx, tenant, user)
	if err != nil {
		return err
	}
	if c.Class != Live {
		return ErrChaosOnRealUserForbidden
	}
	return nil
}
