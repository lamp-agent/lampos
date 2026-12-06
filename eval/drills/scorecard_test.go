package drills

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestScorecardKeepsFailuresIndependent(t *testing.T) {
	good := func(context.Context) ([]Check, error) { return []Check{{Name: "fixture", Passed: true}}, nil }
	bad := func(context.Context) ([]Check, error) { return nil, errors.New("internal fixture detail") }
	card := (Lab{Isolation: bad, Provenance: good, Budgets: good, Brownout: good}).Run(t.Context())
	if card.Passed || card.Suites[0].Passed || !card.Suites[3].Passed {
		t.Fatal(card)
	}
	var b bytes.Buffer
	if err := card.Write(&b, "json"); err != nil || !json.Valid(b.Bytes()) || strings.Contains(b.String(), "internal fixture detail") {
		t.Fatal(err, b.String())
	}
	b.Reset()
	if err := card.Write(&b, "markdown"); err != nil || !strings.Contains(b.String(), "**FAIL**") {
		t.Fatal(err, b.String())
	}
	if err := card.Write(&b, "csv"); err == nil {
		t.Fatal("unknown format accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if (Lab{}).Run(ctx).Suites[0].Failure != "canceled" {
		t.Fatal("cancellation lost")
	}
}
