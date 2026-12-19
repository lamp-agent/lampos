package connectors

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type connectorStore struct {
	db        *sql.DB
	keys      *envelope.KeyRing
	providers map[string]connectorProvider
	http      *http.Client
}

const maxConnectorConnections = 256

var connectorID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func connectorTenant(owner api.Scope) []byte {
	sum := sha256.Sum256([]byte(owner.TenantID))
	return sum[:]
}

func (s *connectorStore) verifyOwner(ctx context.Context, owner api.Scope) error {
	var id string
	return connectorDBError(s.db.QueryRowContext(ctx, `SELECT id::text FROM users
		WHERE tenant_id=$1 AND subject=$2 AND NOT erasing`, connectorTenant(owner), owner.UserID).Scan(&id))
}

func connectorDBError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.ErrNotFound
	}
	// Never surface database input or details to an HTTP caller or adapter.
	if err != nil {
		return errors.New("connector storage operation failed")
	}
	return nil
}

func connectorAAD(owner api.Scope, provider, id, purpose string) []byte {
	return envelope.Context("user_oauth_connections/"+purpose, owner.TenantID, owner.UserID, provider, id)
}

func (s *connectorStore) tokenAAD(owner api.Scope, provider, id, purpose string) []byte {
	if binding := s.providers[provider].binding; binding != "" {
		purpose += "/" + binding
	}
	return connectorAAD(owner, provider, id, purpose)
}

func (s *connectorStore) seal(ctx context.Context, owner api.Scope, provider, id, purpose, token string) ([]byte, error) {
	plaintext := []byte(token)
	defer clear(plaintext)
	return envelope.Seal(ctx, s.keys, s.tokenAAD(owner, provider, id, purpose), plaintext)
}

type connectorRow struct {
	Metadata
	access  []byte
	refresh []byte
}

const connectorMetadataColumns = "c.id::text,c.provider,c.account_label,c.scopes,c.expires_at,c.status,COALESCE(c.mcp_binding,'')"

type connectorScanner interface{ Scan(...any) error }

func scanConnector(scanner connectorScanner, tokens bool) (connectorRow, error) {
	var row connectorRow
	var scopeJSON []byte
	args := []any{&row.ID, &row.Provider, &row.AccountLabel, &scopeJSON, &row.ExpiresAt, &row.Status, &row.mcpBinding}
	if tokens {
		args = append(args, &row.access, &row.refresh)
	}
	if err := scanner.Scan(args...); err != nil {
		return connectorRow{}, connectorDBError(err)
	}
	if err := json.Unmarshal(scopeJSON, &row.Scopes); err != nil || row.Scopes == nil {
		return connectorRow{}, errors.New("invalid connector metadata")
	}
	return row, nil
}

func (s *connectorStore) list(ctx context.Context, owner api.Scope) ([]Metadata, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+connectorMetadataColumns+`
		FROM user_oauth_connections c JOIN users u ON c.user_id=u.id
		WHERE u.tenant_id=$1 AND u.subject=$2 AND NOT u.erasing
		ORDER BY c.created_at,c.id LIMIT $3`, connectorTenant(owner), owner.UserID, maxConnectorConnections)
	if err != nil {
		return nil, connectorDBError(err)
	}
	defer rows.Close()
	out := []Metadata{}
	for rows.Next() {
		conn, err := scanConnector(rows, false)
		if err != nil {
			return nil, err
		}
		out = append(out, conn.Metadata)
	}
	return out, connectorDBError(rows.Err())
}

// Owner and connector rows are always locked in that order. The owner lock
// prevents a late token exchange or refresh from writing past the erasure fence.
func connectorOwnerLock(ctx context.Context, tx *sql.Tx, owner api.Scope, exclusive bool) (string, error) {
	query := `SELECT id::text FROM users WHERE tenant_id=$1 AND subject=$2 AND NOT erasing`
	if exclusive {
		query += " FOR UPDATE"
	} else {
		query += " FOR SHARE"
	}
	var id string
	err := tx.QueryRowContext(ctx, query, connectorTenant(owner), owner.UserID).Scan(&id)
	return id, connectorDBError(err)
}

func connectorExpiry(tokens connectorTokens) *time.Time {
	if tokens.ExpiresIn == 0 {
		return nil
	}
	expiry := time.Now().UTC().Add(time.Duration(tokens.ExpiresIn) * time.Second)
	return &expiry
}

type connectorGrant struct {
	active  string
	revoked string
}

// Each successful authorization gets a new connection ID and fresh envelopes.
// Refreshes preserve that identity. The owner lock makes the comparison and
// replacement indivisible even with concurrent callbacks from other replicas.
func (s *connectorStore) put(ctx context.Context, owner api.Scope, provider, label string, expected connectorGrant, scopes []string, tokens connectorTokens) (Metadata, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Metadata{}, connectorDBError(err)
	}
	defer tx.Rollback()
	userID, err := connectorOwnerLock(ctx, tx, owner, true)
	if err != nil {
		return Metadata{}, err
	}
	var current connectorGrant
	err = tx.QueryRowContext(ctx, `SELECT CASE WHEN status='ACTIVE' THEN id::text ELSE '' END,
		CASE WHEN status='REVOKED' THEN id::text ELSE '' END FROM user_oauth_connections
		WHERE user_id=$1 AND provider=$2 AND account_label=$3 FOR UPDATE`, userID, provider, label).Scan(&current.active, &current.revoked)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Metadata{}, connectorDBError(err)
	}
	if current != expected {
		return Metadata{}, api.ErrConflict
	}
	if errors.Is(err, sql.ErrNoRows) {
		var count int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM user_oauth_connections WHERE user_id=$1`, userID).Scan(&count); err != nil {
			return Metadata{}, connectorDBError(err)
		}
		if count >= maxConnectorConnections {
			return Metadata{}, api.ErrQuotaExceeded
		}
	}

	id := contracts.NewID()
	access, err := s.seal(ctx, owner, provider, id, "access", tokens.Access)
	if err != nil {
		return Metadata{}, err
	}
	var refresh []byte
	if tokens.Refresh != "" {
		refresh, err = s.seal(ctx, owner, provider, id, "refresh", tokens.Refresh)
		if err != nil {
			return Metadata{}, err
		}
	}
	expires := connectorExpiry(tokens)
	scopeData, err := json.Marshal(scopes)
	if err != nil {
		return Metadata{}, err
	}
	binding := s.providers[provider].binding
	_, err = tx.ExecContext(ctx, `INSERT INTO user_oauth_connections
		(id,user_id,provider,account_label,scopes,encrypted_access_token,encrypted_refresh_token,key_version,expires_at,mcp_binding)
		VALUES ($1,$2,$3,$4,$5::jsonb,$6,NULLIF($7::bytea,''::bytea),$8,$9,NULLIF($10::text,''))
		ON CONFLICT (user_id,provider,account_label) DO UPDATE SET id=EXCLUDED.id, created_at=EXCLUDED.created_at,
		scopes=EXCLUDED.scopes, status='ACTIVE', mcp_binding=EXCLUDED.mcp_binding,
		encrypted_access_token=EXCLUDED.encrypted_access_token, encrypted_refresh_token=EXCLUDED.encrypted_refresh_token,
		key_version=EXCLUDED.key_version, expires_at=EXCLUDED.expires_at, updated_at=clock_timestamp()`,
		id, userID, provider, label, string(scopeData), access, refresh, s.keys.ActiveKeyID(), expires, binding)
	if err != nil {
		return Metadata{}, connectorDBError(err)
	}
	if err := tx.Commit(); err != nil {
		return Metadata{}, connectorDBError(err)
	}
	return Metadata{id, provider, label, scopes, expires, "ACTIVE", binding}, nil
}

// The store returns a deterministic created_at,id order. Include all active
// grants for the provider: removing a default can otherwise change the target
// even if the remaining grant is untouched. Routine refreshes may update
// expiry and ciphertext, neither of which identifies the account.
func connectorBinding(owner api.Scope, provider string, rows []Metadata) string {
	fields := []string{"connector-bindings:v1", owner.TenantID, owner.UserID, provider}
	for _, row := range rows {
		if row.Provider == provider && row.Status == "ACTIVE" {
			scopes, _ := json.Marshal(row.Scopes)
			fields = append(fields, row.ID, row.AccountLabel, string(scopes))
		}
	}
	return sha256Hex(envelope.Context(fields...))
}

func (s *connectorStore) captureBindings(ctx context.Context, owner api.Scope, names []string) (map[string]string, error) {
	var bindings map[string]string
	var rows []Metadata
	for _, tool := range connectorCatalog {
		if _, enabled := s.providers[tool.provider]; !enabled || bindings[tool.provider] != "" || !slices.Contains(names, tool.definition.Name) {
			continue
		}
		if bindings == nil {
			var err error
			rows, err = s.list(ctx, owner)
			if err != nil {
				return nil, err
			}
			bindings = make(map[string]string)
		}
		bindings[tool.provider] = connectorBinding(owner, tool.provider, rows)
	}
	return bindings, nil
}

func CheckRunGrant(ctx context.Context, db *sql.DB, req vault.Request, checkpoint json.RawMessage) error {
	var state struct {
		Bindings map[string]string `json:"connector_bindings"`
	}
	// Legacy proposals carry no account binding. Never grant them a newly
	// connected account, even when its label and scopes are identical.
	if json.Unmarshal(checkpoint, &state) != nil || state.Bindings[req.Provider] == "" {
		return api.ErrForbidden
	}
	rows, err := (&connectorStore{db: db}).list(ctx, req.Owner)
	if err != nil {
		return err
	}
	if state.Bindings[req.Provider] != connectorBinding(req.Owner, req.Provider, rows) {
		return api.ErrForbidden
	}
	return nil
}

func (s *connectorStore) revoke(ctx context.Context, owner api.Scope, id string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return connectorDBError(err)
	}
	defer tx.Rollback()
	userID, err := connectorOwnerLock(ctx, tx, owner, false)
	if err != nil {
		return err
	}
	var revoked string
	err = tx.QueryRowContext(ctx, `UPDATE user_oauth_connections SET status='REVOKED',
		encrypted_access_token=''::bytea, encrypted_refresh_token=NULL, token_nonce=NULL, updated_at=clock_timestamp()
		WHERE user_id=$1 AND id=$2 RETURNING id::text`, userID, id).Scan(&revoked)
	if err != nil {
		return connectorDBError(err)
	}
	return connectorDBError(tx.Commit())
}

func (s *connectorStore) Current(ctx context.Context, req vault.Request) (vault.Connection, error) {
	provider, ok := s.providers[req.Provider]
	if !ok || !ValidID(req.ConnectionID) {
		return vault.Connection{}, api.ErrForbidden
	}
	row, err := scanConnector(s.db.QueryRowContext(ctx, `SELECT `+connectorMetadataColumns+`, c.encrypted_access_token, NULL::bytea
		FROM user_oauth_connections c JOIN users u ON c.user_id=u.id WHERE u.tenant_id=$1 AND u.subject=$2
		AND NOT u.erasing AND c.id=$3 AND c.provider=$4 AND c.status='ACTIVE'`,
		connectorTenant(req.Owner), req.Owner.UserID, req.ConnectionID, req.Provider), true)
	if err != nil {
		return vault.Connection{}, err
	}
	if row.mcpBinding != provider.binding || !scopesContain(provider.Scopes, row.Scopes) {
		return vault.Connection{}, api.ErrForbidden
	}
	conn := vault.Connection{Scopes: row.Scopes, Revision: row.access}
	if row.ExpiresAt != nil {
		conn.ExpiresAt = *row.ExpiresAt
	}
	return conn, nil
}

func (s *connectorStore) Open(ctx context.Context, req vault.Request, revision []byte) ([]byte, error) {
	var access []byte
	err := s.db.QueryRowContext(ctx, `SELECT c.encrypted_access_token FROM user_oauth_connections c JOIN users u ON c.user_id=u.id
		WHERE u.tenant_id=$1 AND u.subject=$2 AND NOT u.erasing AND c.id=$3 AND c.provider=$4 AND c.status='ACTIVE'
		AND c.encrypted_access_token=$5 AND (c.expires_at IS NULL OR c.expires_at>clock_timestamp())`,
		connectorTenant(req.Owner), req.Owner.UserID, req.ConnectionID, req.Provider, revision).Scan(&access)
	if err != nil {
		return nil, connectorDBError(err)
	}
	return envelope.Open(ctx, s.keys, s.tokenAAD(req.Owner, req.Provider, req.ConnectionID, "access"), access)
}

func (s *connectorStore) Refresh(ctx context.Context, req vault.Request, before time.Time) error {
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	p, ok := s.providers[req.Provider]
	if !ok || !ValidID(req.ConnectionID) {
		return api.ErrForbidden
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return connectorDBError(err)
	}
	defer tx.Rollback()
	userID, err := connectorOwnerLock(ctx, tx, req.Owner, false)
	if err != nil {
		return err
	}
	row, err := scanConnector(tx.QueryRowContext(ctx, `SELECT `+connectorMetadataColumns+`, c.encrypted_access_token,c.encrypted_refresh_token
		FROM user_oauth_connections c WHERE c.user_id=$1 AND c.id=$2 AND c.provider=$3 AND c.status='ACTIVE' FOR UPDATE`,
		userID, req.ConnectionID, req.Provider), true)
	if err != nil {
		return err
	}
	if row.mcpBinding != p.binding {
		return api.ErrForbidden
	}
	if row.ExpiresAt == nil || row.ExpiresAt.After(before) {
		return nil
	}
	if len(row.refresh) == 0 {
		if row.ExpiresAt.After(time.Now()) {
			return nil
		}
		return api.ErrForbidden
	}
	if !scopesContain(p.Scopes, row.Scopes) || !scopesContain(row.Scopes, req.Scopes) {
		return api.ErrForbidden
	}
	plain, err := envelope.Open(ctx, s.keys, s.tokenAAD(req.Owner, req.Provider, row.ID, "refresh"), row.refresh)
	if err != nil {
		return err
	}
	defer clear(plain)

	tokens, scopes, err := p.exchange(ctx, s.http, "", "", string(plain), row.Scopes)
	if err != nil {
		return err
	}
	access, err := s.seal(ctx, req.Owner, req.Provider, row.ID, "access", tokens.Access)
	if err != nil {
		return err
	}
	// Re-encrypt the retained refresh token under the active wrapping key.
	if tokens.Refresh == "" {
		tokens.Refresh = string(plain)
	}
	refresh, err := s.seal(ctx, req.Owner, req.Provider, row.ID, "refresh", tokens.Refresh)
	if err != nil {
		return err
	}
	scopeData, err := json.Marshal(scopes)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE user_oauth_connections
		SET encrypted_access_token=$1, encrypted_refresh_token=$2, key_version=$3, scopes=$4::jsonb,
		expires_at=$5, updated_at=clock_timestamp() WHERE id=$6 AND user_id=$7 AND status='ACTIVE'`,
		access, refresh, s.keys.ActiveKeyID(), string(scopeData), connectorExpiry(tokens), row.ID, userID)
	if err != nil {
		return connectorDBError(err)
	}
	return connectorDBError(tx.Commit())
}

func sha256Hex(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func ValidID(id string) bool { return connectorID.MatchString(id) }
