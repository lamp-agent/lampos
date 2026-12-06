package envelope

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"unicode/utf8"
)

// CredentialRef is derived from the authorized owner and a trusted integration
// binding. Deployment-managed MCP/webhook clients may also keep env-only refs.
type CredentialRef struct {
	TenantID, UserID string
	Kind, Provider   string
}

func (r CredentialRef) aad() ([]byte, error) {
	switch r.Kind {
	case "third_party", "mcp", "webhook":
	default:
		return nil, ErrInvalid
	}
	for _, s := range []string{r.TenantID, r.UserID, r.Provider} {
		if s == "" || len(s) > 255 || !utf8.ValidString(s) {
			return nil, ErrInvalid
		}
	}
	tenant := sha256.Sum256([]byte(r.TenantID))
	return Context(CredentialField, hex.EncodeToString(tenant[:]), r.UserID, r.Kind, r.Provider), nil
}

type Credentials struct {
	DB   *sql.DB
	Keys KeyWrapper
}

func (c Credentials) Put(ctx context.Context, ref CredentialRef, secret []byte) error {
	aad, err := ref.aad()
	if err != nil {
		return err
	}
	sealed, err := Seal(ctx, c.Keys, aad, secret)
	if err != nil {
		return err
	}
	var stored bool
	return c.DB.QueryRowContext(ctx, `INSERT INTO user_credentials(user_id,kind,provider,secret)
	    SELECT id,$3,$4,$5 FROM users WHERE tenant_id=sha256(convert_to($1,'UTF8')) AND subject=$2 AND NOT erasing FOR KEY SHARE
	    ON CONFLICT(user_id,kind,provider) DO UPDATE SET secret=excluded.secret RETURNING true`,
		ref.TenantID, ref.UserID, ref.Kind, ref.Provider, sealed).Scan(&stored)
}

func (c Credentials) Get(ctx context.Context, ref CredentialRef) ([]byte, error) {
	aad, err := ref.aad()
	if err != nil {
		return nil, err
	}
	var sealed []byte
	err = c.DB.QueryRowContext(ctx, `SELECT c.secret FROM user_credentials c JOIN users u ON u.id=c.user_id
	    WHERE u.tenant_id=sha256(convert_to($1,'UTF8')) AND u.subject=$2 AND NOT u.erasing AND c.kind=$3 AND c.provider=$4`,
		ref.TenantID, ref.UserID, ref.Kind, ref.Provider).Scan(&sealed)
	if err != nil {
		return nil, err
	}
	return Open(ctx, c.Keys, aad, sealed)
}
