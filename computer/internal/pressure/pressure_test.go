package pressure

import (
	"math"
	"testing"
)

func TestMemoryWatermark(t *testing.T) {
	for _, tc := range []struct {
		total, available uint64
		high             bool
	}{
		{100, 21, false}, {100, 20, false}, {100, 19, true},
		{101, 20, true}, {101, 21, false}, {0, 0, true},
		{math.MaxUint64, math.MaxUint64 / 5, false},
	} {
		if aboveWatermark(tc.total, tc.available) != tc.high {
			t.Fatal(tc)
		}
	}
}
