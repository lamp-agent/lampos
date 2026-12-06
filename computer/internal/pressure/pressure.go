// Package pressure samples host memory for best-effort admission. It never
// limits a committed operation or changes the scheduler's reserved resources.
package pressure

import (
	"sync"
	"time"
)

var sample struct {
	sync.Mutex
	at   time.Time
	high bool
}

// High shares a short-lived measurement across concurrent draft notifications.
func High() bool {
	sample.Lock()
	defer sample.Unlock()
	if time.Since(sample.at) >= time.Second {
		sample.high = hostPressure()
		sample.at = time.Now()
	}
	return sample.high
}

func aboveWatermark(total, available uint64) bool {
	// Require at least ceil(total/5) available without overflowing.
	return total == 0 || available > total || available < (total-1)/5+1
}
