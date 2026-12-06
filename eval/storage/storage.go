// Package storage persists immutable, owner-scoped evaluation reports.
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

var ErrNotFound = errors.New("evaluation report not found")

const MaxReportBytes = 64 << 20
const MaxListLimit = 100

// List returns summary records without trajectories. The cursor is the last
// visible report ID of the preceding page in descending (started_at,id) order.
type Repository interface {
	Save(context.Context, api.Scope, eval.RunResult) error
	Get(context.Context, api.Scope, string) (eval.RunResult, error)
	List(context.Context, api.Scope, string, int) ([]Summary, error)
}

type VariantSummary struct {
	Variant eval.Variant                     `json:"variant"`
	Metrics eval.AggregateMetrics            `json:"metrics"`
	Tracks  map[string]eval.AggregateMetrics `json:"tracks,omitempty"`
}

type Summary struct {
	eval.AgentTarget
	IncompleteReason string           `json:"incomplete_reason,omitempty"`
	Mode             string           `json:"mode,omitempty"`
	CassetteMode     string           `json:"cassette_mode,omitempty"`
	InjectFaults     bool             `json:"inject_faults,omitempty"`
	ID               string           `json:"id"`
	Source           string           `json:"source,omitempty"`
	Suite            string           `json:"suite"`
	DatasetSHA256    string           `json:"dataset_sha256,omitempty"`
	StartedAt        time.Time        `json:"started_at"`
	FinishedAt       time.Time        `json:"finished_at"`
	K                int              `json:"k"`
	Variants         []VariantSummary `json:"variants"`
}

func summarize(r eval.RunResult) Summary {
	s := Summary{AgentTarget: r.AgentTarget, IncompleteReason: r.IncompleteReason, Mode: r.Mode, CassetteMode: r.CassetteMode, InjectFaults: r.InjectFaults, ID: r.ID, Source: r.Source, Suite: r.Suite, DatasetSHA256: r.DatasetSHA256, StartedAt: r.StartedAt, FinishedAt: r.FinishedAt, K: r.K, Variants: make([]VariantSummary, 0, len(r.Variants))}
	for _, v := range r.Variants {
		s.Variants = append(s.Variants, VariantSummary{Variant: v.Variant, Metrics: v.Metrics, Tracks: v.Tracks})
	}
	return s
}

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
var datasetDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func validateID(id string) error {
	if !uuidPattern.MatchString(id) {
		return fmt.Errorf("%w: invalid evaluation run ID", api.ErrInvalid)
	}
	return nil
}

func validateOwner(o api.Scope) error {
	if err := o.Validate(); err != nil {
		return err
	}
	if utf8.RuneCountInString(o.UserID) > 255 || strings.IndexByte(o.UserID, 0) >= 0 {
		return fmt.Errorf("%w: invalid user subject", api.ErrInvalid)
	}
	return nil
}

func validateList(o api.Scope, before string, limit int) error {
	if err := validateOwner(o); err != nil {
		return err
	}
	if limit < 1 || limit > MaxListLimit {
		return fmt.Errorf("%w: list limit must be 1..%d", api.ErrInvalid, MaxListLimit)
	}
	if before != "" {
		return validateID(before)
	}
	return nil
}

// Every completed matrix has one immutable outcome per (variant,case,trial).
// Reject incomplete imports before they can appear in a comparison.
func ValidateRun(r eval.RunResult) error {
	_, err := encodeRun(r)
	return err
}

func encodeRun(r eval.RunResult) ([]byte, error) {
	switch r.IncompleteReason {
	case "", eval.RunInterrupted, eval.CassetteValidationFailed:
	default:
		return nil, fmt.Errorf("%w: unknown incomplete run reason", api.ErrInvalid)
	}
	switch r.CassetteMode {
	case "", "record", "replay":
	default:
		return nil, fmt.Errorf("%w: unknown cassette mode", api.ErrInvalid)
	}
	if err := validateID(r.ID); err != nil {
		return nil, err
	}
	if r.DatasetSHA256 != "" && !datasetDigestPattern.MatchString(r.DatasetSHA256) {
		return nil, fmt.Errorf("%w: invalid dataset SHA-256", api.ErrInvalid)
	}
	if !r.AgentTarget.Valid() || strings.TrimSpace(r.Suite) == "" || r.K < 1 || len(r.Variants) == 0 || r.StartedAt.IsZero() || r.FinishedAt.Before(r.StartedAt) {
		return nil, fmt.Errorf("%w: incomplete evaluation report", api.ErrInvalid)
	}
	names := make(map[string]bool)
	var expected map[string]int
	for _, v := range r.Variants {
		name := v.Variant.Name
		if strings.TrimSpace(name) == "" || names[name] || len(v.Trials) == 0 {
			return nil, fmt.Errorf("%w: missing or repeated evaluation variant", api.ErrInvalid)
		}
		names[name] = true
		type key struct {
			caseID string
			trial  int
		}
		seen := make(map[key]bool, len(v.Trials))
		counts := make(map[string]int)
		for _, t := range v.Trials {
			k := key{t.CaseID, t.Trial}
			if strings.TrimSpace(t.CaseID) == "" || t.Trial < 1 || t.Trial > r.K || seen[k] {
				return nil, fmt.Errorf("%w: invalid or repeated evaluation trial", api.ErrInvalid)
			}
			if !t.Episode.AgentTarget.Valid() || (r.AgentID != "" && t.Status != eval.TrialError && r.AgentTarget != t.Episode.AgentTarget) {
				return nil, fmt.Errorf("%w: trial agent differs from its matrix", api.ErrInvalid)
			}
			switch t.Status {
			case eval.TrialPassed, eval.TrialFailed, eval.TrialError:
			default:
				return nil, fmt.Errorf("%w: invalid evaluation status", api.ErrInvalid)
			}
			seen[k] = true
			counts[t.CaseID]++
		}
		for _, n := range counts {
			if n != r.K {
				return nil, fmt.Errorf("%w: missing evaluation trials", api.ErrInvalid)
			}
		}
		if expected == nil {
			expected = counts
		} else if !maps.Equal(expected, counts) {
			return nil, fmt.Errorf("%w: variants cover different cases", api.ErrInvalid)
		}
	}
	b, err := json.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("%w: encode evaluation report: %v", api.ErrInvalid, err)
	}
	if len(b) > MaxReportBytes {
		return nil, fmt.Errorf("%w: evaluation report exceeds %d bytes", api.ErrInvalid, MaxReportBytes)
	}
	return b, nil
}

// The database ordering key has microsecond precision. Use the same key in
// standalone storage even when the report records nanosecond timestamps.
func compareSummary(a, b Summary) int {
	at, bt := a.StartedAt.Truncate(time.Microsecond), b.StartedAt.Truncate(time.Microsecond)
	if cmp := bt.Compare(at); cmp != 0 {
		return cmp
	}
	return strings.Compare(b.ID, a.ID)
}

func page(rows []Summary, before string, limit int) ([]Summary, error) {
	slices.SortFunc(rows, compareSummary)
	if before != "" {
		i := slices.IndexFunc(rows, func(s Summary) bool { return s.ID == before })
		if i < 0 {
			return nil, ErrNotFound
		}
		rows = rows[i+1:]
	}
	return rows[:min(limit, len(rows))], nil
}
