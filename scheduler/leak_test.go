package scheduler

import (
	"testing"

	"go.uber.org/goleak"
)

// go-redis starts its process-wide clock in init, before any client exists.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m, goleak.IgnoreTopFunction("github.com/redis/go-redis/v9/internal/pool.startGlobalTimeCache.func1"))
}
