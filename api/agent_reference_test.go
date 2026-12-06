package api

import "testing"

func TestSystemAgentReferences(t *testing.T) {
	for _, tc := range []struct {
		ref, id string
		pin     int
	}{
		{"sys.travel-planner", "sys.travel-planner", 0}, {"sys.travel-planner@stable", "sys.travel-planner", 0}, {"sys.travel-planner@v17", "sys.travel-planner", 17}, {"museum-concierge", "museum-concierge", 0},
	} {
		id, n, err := ParseAgentReference(tc.ref)
		if err != nil || id != tc.id || n != tc.pin {
			t.Fatal(tc, id, n, err)
		}
	}
	for _, ref := range []string{"sys.", ".travel", "sys.sys.one", "sys.CON", "sys.con", "sys.deep@v0", "sys.deep@v01", "sys.deep@v+1", "sys.deep@v2147483648", "sys.deep@", "sys.deep@@stable", "custom@stable", "sys/deep", "sys.deep@V4", "sys.deep@v1/.."} {
		if _, _, err := ParseAgentReference(ref); err == nil {
			t.Errorf("accepted %q", ref)
		}
	}
	if ValidAgentID("sys.deep@v1") || IsSystemAgentID("sys.deep@stable") {
		t.Fatal("channel accepted as a canonical ID")
	}
}
