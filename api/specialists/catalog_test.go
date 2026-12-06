package specialists

import "testing"

func TestReferenceMatchesOnlyReleasedFixtureRevision(t *testing.T) {
	const id = "sys.travel-planner"
	b := Reference(id, 1)
	if b == nil || b.Source != "reference" || b.Track != Track(id) || b.Cases == 0 {
		t.Fatal("missing release reference")
	}
	b.Source = "candidate"
	if Reference(id, 1).Source != "reference" || Reference(id, 2) != nil || Reference("sys.unknown", 1) != nil {
		t.Fatal("reference evidence escaped its release")
	}
}
