package preview

import (
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/redis/go-redis/v9"
)

func TestValkeyTwoGatewayPreviewTickets(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("requires LAMP_TEST_VALKEY_ADDR")
	}
	one := redis.NewClient(&redis.Options{Addr: addr})
	two := redis.NewClient(&redis.Options{Addr: addr})
	defer one.Close()
	defer two.Close()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	raw, exp, err := keys[identity.Gateway].MintPreview(identity.PreviewGrant{Owner: api.Scope{TenantID: "preview", UserID: "ticket"}, SessionID: "session", RunID: "run", AgentID: api.DefaultAgentID, AgentVersion: 1, SandboxID: "sandbox", Port: 5173}, "https://preview.site.test")
	if err != nil {
		t.Fatal(err)
	}
	id := Label(raw)
	key := "lamp:preview:" + id
	if err = (RedisTickets{one}).Put(t.Context(), id, raw, exp); err != nil {
		t.Fatal(err)
	}
	defer one.Del(t.Context(), key)
	stored, err := (RedisTickets{two}).Get(t.Context(), id)
	if err != nil || stored != raw {
		t.Fatal("second gateway could not redeem ticket", err)
	}
	ttl, err := two.PTTL(t.Context(), key).Result()
	if err != nil || ttl <= 0 || ttl > identity.PreviewLifetime || ttl < identity.PreviewLifetime-30*time.Second {
		t.Fatal("invalid ticket retention", ttl, err)
	}
}
