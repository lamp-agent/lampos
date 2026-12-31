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

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(gatewayTests{m})
}
