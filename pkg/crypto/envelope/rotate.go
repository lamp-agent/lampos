package envelope

import (
	"context"
	"database/sql"
)

const (
	WebhookField    = "tenant_apps.webhook_signing_secret"
	PushField       = "a2a_push_configs.signing_key"
	CredentialField = "user_credentials.secret"
)

// Rewrap changes the KEK without decrypting or replacing the payload. Both
// the old and new KMS requests authenticate the exact field and owner.
func (r *KeyRing) Rewrap(ctx context.Context, aad, encoded []byte) ([]byte, error) {
	v, err := decode(ctx, r, aad, encoded)
	if err != nil {
		return nil, err
	}
	dek, err := r.Unwrap(ctx, v.KeyID, v.Wrapped, aad)
	defer clear(dek)
	if err != nil || len(dek) != 32 {
		return nil, ErrKey
	}
	v.KeyID, v.Wrapped, err = r.Wrap(ctx, dek, aad)
	if err != nil || len(v.Wrapped) == 0 || len(v.Wrapped) > 16384 {
		return nil, ErrKey
	}
	return encode(v)
}

// RotateBatch is an operator action after all readers have received the new
// KEK. No database connection is held across KMS calls. A concurrent edit or
// deletion wins the compare-and-swap, so no credential can be resurrected.
// Repeat until no old records are selected. A partial batch is safe to retry.
func RotateBatch(ctx context.Context, db *sql.DB, ring *KeyRing, fromKeyID string, limit int) (int, error) {
	if db == nil || ring == nil || !ring.allowed[fromKeyID] || ring.active == fromKeyID || limit < 1 || limit > 256 {
		return 0, ErrInvalid
	}
	rows, err := db.QueryContext(ctx, `SELECT * FROM (
	    SELECT 'webhook',id,webhook_url,'','','',webhook_signing_secret AS sealed FROM tenant_apps WHERE webhook_url<>''
	    UNION ALL SELECT 'push',run_id::text,endpoint,'','','',signing_key FROM a2a_push_configs
	    UNION ALL SELECT 'credential',u.id::text,encode(u.tenant_id,'hex'),u.subject,c.kind,c.provider,c.secret
	        FROM user_credentials c JOIN users u ON c.user_id=u.id WHERE NOT u.erasing
	) AS secrets WHERE convert_from(nullif(substring(sealed FROM 9),''::bytea),'UTF8')::jsonb->>'key_id'=$1 LIMIT $2`, fromKeyID, limit)
	if err != nil {
		return 0, err
	}
	type entry struct {
		field, id, scope, subject, kind, provider string
		sealed                                    []byte
	}
	defer rows.Close()
	batch := make([]entry, 0, limit)
	for rows.Next() {
		var v entry
		if err := rows.Scan(&v.field, &v.id, &v.scope, &v.subject, &v.kind, &v.provider, &v.sealed); err != nil {
			return 0, err
		}
		batch = append(batch, v)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for i, v := range batch {
		var aad []byte
		var query string
		args := []any{nil, v.id, v.sealed}
		switch v.field {
		case "webhook":
			aad = Context(WebhookField, v.id, v.scope)
			query = `UPDATE tenant_apps SET webhook_signing_secret=$1 WHERE id=$2 AND webhook_signing_secret=$3 AND webhook_url=$4`
			args = append(args, v.scope)
		case "push":
			aad = Context(PushField, v.id, v.scope)
			query = `UPDATE a2a_push_configs SET signing_key=$1 WHERE run_id=$2 AND signing_key=$3 AND endpoint=$4`
			args = append(args, v.scope)
		case "credential":
			aad = Context(CredentialField, v.scope, v.subject, v.kind, v.provider)
			query = `UPDATE user_credentials SET secret=$1 WHERE user_id=$2 AND secret=$3 AND kind=$4 AND provider=$5`
			args = append(args, v.kind, v.provider)
		default:
			return i, ErrInvalid
		}
		args[0], err = ring.Rewrap(ctx, aad, v.sealed)
		if err != nil {
			return i, err
		}
		if _, err = db.ExecContext(ctx, query, args...); err != nil {
			return i, err
		}
	}
	return len(batch), nil
}
