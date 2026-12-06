package outbox

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
)

// WithLocalWrappingKey binds secret writes and reads on this store to a supplied
// wrapping key. The default store resolves the deployment's current key ring.
func (p Postgres) WithLocalWrappingKey(id string, key []byte) (Postgres, error) {
	ring, err := envelope.NewLocal(id, map[string][]byte{id: key})
	if err != nil {
		return Postgres{}, err
	}
	p.keys = ring
	return p, nil
}

func (p Postgres) keyRing() (*envelope.KeyRing, error) {
	if p.keys != nil {
		return p.keys, nil
	}
	return envelope.FromEnvironment()
}

func (p Postgres) sealKey(ctx context.Context, field, id, endpoint string, key []byte) ([]byte, error) {
	keys, err := p.keyRing()
	if err != nil {
		return nil, err
	}
	return envelope.Seal(ctx, keys, envelope.Context(field, id, endpoint), key)
}

func (p Postgres) openKey(ctx context.Context, field, id, endpoint string, key []byte) ([]byte, error) {
	keys, err := p.keyRing()
	if err != nil {
		return nil, err
	}
	return envelope.Open(ctx, keys, envelope.Context(field, id, endpoint), key)
}

const webhookField = envelope.WebhookField
const pushField = envelope.PushField

func (p Postgres) SealWebhook(ctx context.Context, id, endpoint string, key []byte) ([]byte, error) {
	if endpoint == "" && len(key) == 0 {
		return []byte{}, nil
	}
	if endpoint == "" || len(key) < 32 || len(key) > 1024 {
		return nil, envelope.ErrInvalid
	}
	return p.sealKey(ctx, webhookField, id, endpoint, key)
}

func (p Postgres) OpenWebhook(ctx context.Context, id, endpoint string, key []byte) ([]byte, error) {
	if endpoint == "" && len(key) == 0 {
		return []byte{}, nil
	}
	return p.openKey(ctx, webhookField, id, endpoint, key)
}

// WebhookDestination is shared by the runtime and the delivery worker.
// A missing KEK is a delivery error, never a disabled subscription.
func (p Postgres) WebhookDestination(ctx context.Context, id string) (string, []byte, bool, error) {
	if scope, ok := traffic.FromContext(ctx); ok && scope.Class == traffic.DrillShadow {
		return "", nil, false, traffic.ErrChaosOnRealUserForbidden
	}
	if traffic.Reserved(id) {
		return "", nil, false, nil
	}
	var endpoint string
	var key []byte
	err := p.DB.QueryRowContext(ctx, `SELECT webhook_url,webhook_signing_secret FROM tenant_apps
	    WHERE id=$1 AND status='ACTIVE' AND webhook_url<>''`, id).Scan(&endpoint, &key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	plain, err := p.OpenWebhook(ctx, id, endpoint, key)
	return endpoint, plain, err == nil, err
}
