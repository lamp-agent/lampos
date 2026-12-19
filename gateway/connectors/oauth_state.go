package connectors

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/redis/go-redis/v9"
)

const OAuthStateTTL = 10 * time.Minute

type oauthStateEntry struct {
	value   []byte
	expires time.Time
}

type OAuthStateMemory struct {
	mu      sync.Mutex
	entries map[string]oauthStateEntry
}

func SetOAuthState(ctx context.Context, cache *redis.Client, memory *OAuthStateMemory, namespace, state string, value any) error {
	key := "lamp:oauth-state:v1:" + namespace + ":" + state
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if cache != nil {
		created, err := cache.SetNX(ctx, key, raw, OAuthStateTTL).Result()
		if err != nil {
			return err
		}
		if !created {
			return api.ErrConflict
		}
		return nil
	}
	if memory == nil {
		return errors.New("OAuth state storage is unavailable")
	}
	memory.mu.Lock()
	defer memory.mu.Unlock()
	if memory.entries == nil {
		memory.entries = make(map[string]oauthStateEntry)
	}
	now := time.Now()
	for k, entry := range memory.entries {
		if !entry.expires.After(now) {
			delete(memory.entries, k)
		}
	}
	if _, exists := memory.entries[key]; exists || len(memory.entries) >= 4096 {
		return api.ErrConflict
	}
	memory.entries[key] = oauthStateEntry{value: raw, expires: now.Add(OAuthStateTTL)}
	return nil
}

func ConsumeOAuthState(ctx context.Context, cache *redis.Client, memory *OAuthStateMemory, namespace, state string, out any) error {
	key := "lamp:oauth-state:v1:" + namespace + ":" + state
	if cache != nil {
		raw, err := cache.GetDel(ctx, key).Bytes()
		if errors.Is(err, redis.Nil) {
			return api.ErrForbidden
		}
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, out)
	}
	if memory == nil {
		return errors.New("OAuth state storage is unavailable")
	}
	memory.mu.Lock()
	entry, found := memory.entries[key]
	delete(memory.entries, key)
	memory.mu.Unlock()
	if !found || !entry.expires.After(time.Now()) {
		return api.ErrForbidden
	}
	return json.Unmarshal(entry.value, out)
}

func NewOAuthState() (state, browserProof string, err error) {
	state, err = identity.OAuthNonce()
	if err != nil {
		return "", "", err
	}
	browserProof, err = identity.OAuthNonce()
	return state, browserProof, err
}

func OAuthStateKey(state, browserProof string) string {
	return authn.CredentialDigest(state + "." + browserProof)
}

func oauthStateCookie(namespace, state string, secure bool) string {
	name := "lamp_oauth_" + namespace + "_" + state
	if secure {
		return "__Host-" + name
	}
	return name
}

func WriteOAuthCookie(w http.ResponseWriter, namespace, state, proof string, secure bool) {
	maxAge := int(OAuthStateTTL.Seconds())
	if proof == "" {
		maxAge = -1
	}
	http.SetCookie(w, &http.Cookie{
		Name: oauthStateCookie(namespace, state, secure), Value: proof, Path: "/", HttpOnly: true,
		MaxAge: maxAge, Secure: secure, SameSite: http.SameSiteLaxMode,
	})
}

func ReadOAuthCookie(r *http.Request, namespace, state string, secure bool) (string, error) {
	if !ValidOAuthNonce(state) {
		return "", api.ErrForbidden
	}
	cookie, err := r.Cookie(oauthStateCookie(namespace, state, secure))
	if err != nil || !ValidOAuthNonce(cookie.Value) {
		return "", api.ErrForbidden
	}
	return cookie.Value, nil
}

func ValidOAuthNonce(v string) bool {
	if len(v) != 43 {
		return false
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(v)
	return err == nil && len(b) == 32
}
