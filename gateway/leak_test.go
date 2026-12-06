package gateway

import (
	"net/http"
	"testing"

	"go.uber.org/goleak"
)

type gatewayTests struct{ *testing.M }

func (tests gatewayTests) Run() int {
	// MinIO runs outside the test process. Its keep-alive pool has no
	// httptest.Server.Close to drive idle connections to EOF at teardown.
	defer http.DefaultClient.CloseIdleConnections()
	return tests.M.Run()
}

// go-redis starts its process-wide clock in init, before any client exists.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(gatewayTests{m}, goleak.IgnoreTopFunction("github.com/redis/go-redis/v9/internal/pool.startGlobalTimeCache.func1"))
}
