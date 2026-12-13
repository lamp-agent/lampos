package api

import "testing"

func TestRunEventIDStorageCompatibility(t *testing.T) {
	// Frozen v1 example. Readers must still find events committed before
	// Scheduler and Runtime shared this derivation.
	const id = "93682098-a13b-4af2-9349-ee45bd6046bc"
	const want = "2b904c5b-3bfa-80a1-9028-21cebeda9993"
	if RunEventID(id, 23, 0) != want || RunEventID(id, 23, 1) == want || RunEventID(id, 22, 0) == want {
		t.Fatal("run event addresses changed")
	}
}
