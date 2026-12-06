package compliance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
)

// EraseViews invokes the projection owner's SQL contract on a configured BFF
// database. A missing contract is a deployment error, not a successful purge.
func EraseViews(ctx context.Context, db *sql.DB, owner api.Scope) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if db == nil {
		return errors.New("missing app projection database")
	}
	var absent bool
	if err := db.QueryRowContext(ctx, `SELECT lamp_app.erase_owner($1)`, ownerkeys.Digest(owner)).Scan(&absent); err != nil {
		return fmt.Errorf("erase app projections: %w", err)
	}
	if !absent {
		return errors.New("app projections remain")
	}
	return nil
}
