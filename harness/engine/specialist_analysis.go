package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/builtins"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type analyticQuery struct {
	Format string `json:"format"`
	Column string `json:"column"`
	Table  string `json:"table,omitempty"`
}

type analyticRequest struct {
	Dataset []byte `json:"dataset"`
	Format  string `json:"format"`
	Column  string `json:"column"`
	Table   string `json:"table,omitempty"`
}
type analysisNumbers struct {
	SourceSHA    string `json:"source_sha256"`
	Count        int    `json:"count"`
	NullCount    int    `json:"null_count"`
	OutlierCount int    `json:"outlier_count"`
	Sum          string `json:"sum"`
	Min          string `json:"min"`
	Max          string `json:"max"`
	Mean         string `json:"mean"`
}

type analysisReceipt struct {
	analysisNumbers
	Query    analyticQuery `json:"query"`
	Dataset  string        `json:"dataset_artifact_id"`
	Bundle   string        `json:"skill_bundle_digest"`
	JobHash  string        `json:"job_sha256"`
	TableURI string        `json:"table_artifact_uri"`
	ChartURI string        `json:"chart_artifact_uri"`
}

var dbIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z_0-9]{0,62}$`)
var finiteDecimal = regexp.MustCompile(`^-?[0-9]{1,27}(?:\.[0-9]{1,18})?$`)

func analyticalInput(ctx context.Context, db artifacts.Store, owner api.Scope, session, source string, constraints json.RawMessage) (analyticRequest, string, error) {
	var in analyticRequest
	var spec analyticQuery
	if json.Unmarshal(constraints, &spec) != nil || len(spec.Column) == 0 || len(spec.Column) > 128 || strings.ContainsAny(spec.Column, "\x00\r\n") {
		return in, "", api.ErrInvalid
	}
	if spec.Format != "json" && spec.Format != "csv" && (spec.Format != "sqlite" || !dbIdentifier.MatchString(spec.Table) || !dbIdentifier.MatchString(spec.Column)) {
		return in, "", api.ErrInvalid
	}
	if spec.Format != "sqlite" && spec.Table != "" {
		return in, "", api.ErrInvalid
	}
	asset, ok := db.(artifacts.AssetStore)
	if !ok {
		return in, "", api.ErrForbidden
	}
	ref, reader, err := asset.OpenReference(ctx, owner, session, source, specialistDataLimit)
	if err != nil {
		return in, "", err
	}
	defer reader.Close()
	raw, err := io.ReadAll(io.LimitReader(reader, specialistDataLimit+1))
	if err != nil {
		return in, "", err
	}
	digest := sha256.Sum256(raw)
	if len(raw) == 0 || len(raw) > specialistDataLimit || ref.ID != source || ref.Size != int64(len(raw)) || hex.EncodeToString(digest[:]) != ref.SHA256 {
		return in, "", api.ErrConflict
	}
	in = analyticRequest{Dataset: raw, Format: spec.Format, Column: spec.Column, Table: spec.Table}
	return in, ref.SHA256, nil
}

// Inject the single object authorized at delegation. Neither an overridden
// path nor model-provided bytes, arguments or environment reach the script.
func (s *runStep) bindAnalysisJob(ctx context.Context, c providers.ToolCall, op string) (providers.ToolCall, error) {
	if s.session.AgentID != analystSpecialist || c.Name != "run_skill_script" {
		return c, nil
	}
	var q struct {
		Skill  string `json:"skill"`
		Script string `json:"script"`
	}
	if builtins.ParseArgs(c.Arguments, &q) != nil || q.Skill != analyticSkill || q.Script != analyticScript {
		return c, api.ErrForbidden
	}
	if !s.profile.grants("read_artifact") {
		return c, api.ErrForbidden
	}
	lane, digest := s.profile.SkillBundle(analyticSkill)
	if lane != hands.WorkerLane || digest == "" {
		return c, api.ErrForbidden
	}
	var input specialistWork
	if json.Unmarshal([]byte(s.in.Text), &input) != nil || len(input.Artifacts) != 1 {
		return c, api.ErrInvalid
	}
	active, err := s.specialistReportContext(ctx)
	if err != nil {
		return c, err
	}
	source := input.Artifacts[0]
	// This check and the scoped storage read use the same immutable run input.
	if specialistArtifactSession(active, s.session, source) != s.run.ParentSessionID {
		return c, api.ErrForbidden
	}
	if err = chargeTool(active, op+":dataset-read"); err != nil {
		return c, err
	}
	body, hash, err := analyticalInput(active, s.h.cfg.Artifacts, s.run.Owner, s.run.ParentSessionID, source, input.Constraints)
	if err != nil {
		return c, err
	}
	b, err := json.Marshal(map[string]any{"skill": q.Skill, "script": q.Script, "stdin": body})
	if err != nil {
		return c, err
	}
	c.Arguments = string(b)
	s.analysisSource = hash
	return c, nil
}

func validateNumbers(raw json.RawMessage, hash string) (analysisNumbers, error) {
	var v analysisNumbers
	if len(raw) > 4096 || builtins.ParseArgs(string(raw), &v) != nil || v.SourceSHA != hash || len(hash) != 64 || v.Count <= 0 || v.Count > 20000 || v.NullCount < 0 || v.NullCount > 20000-v.Count || v.OutlierCount < 0 || v.OutlierCount > v.Count {
		return v, api.ErrInvalid
	}
	values := make([]*big.Rat, 0, 4)
	for _, f := range []string{v.Min, v.Mean, v.Max, v.Sum} {
		if !finiteDecimal.MatchString(f) {
			return v, api.ErrInvalid
		}
		n, ok := new(big.Rat).SetString(f)
		if !ok {
			return v, api.ErrInvalid
		}
		values = append(values, n)
	}
	if values[0].Cmp(values[1]) > 0 || values[1].Cmp(values[2]) > 0 {
		return v, api.ErrInvalid
	}
	n := big.NewRat(int64(v.Count), 1)
	mean := new(big.Rat).Quo(values[3], n)
	if mean.Cmp(values[0]) < 0 || mean.Cmp(values[2]) > 0 {
		return v, api.ErrInvalid
	}
	// The sandbox rounds the mean to 18 decimal places.
	diff := new(big.Rat).Sub(mean, values[1])
	diff.Abs(diff)
	if diff.Cmp(big.NewRat(1, 2000000000000000000)) > 0 {
		return v, api.ErrInvalid
	}
	return v, nil
}

// The chart has only fixed markup and host-checked decimal values. No SVG,
// spreadsheet formulas or labels from a model or an uploaded file are emitted.
func analysisArtifacts(v analysisNumbers) ([]byte, []byte) {
	var table, chart bytes.Buffer
	w := csv.NewWriter(&table)
	_ = w.Write([]string{"statistic", "value"})
	for _, p := range [][2]string{{"count", strconv.Itoa(v.Count)}, {"null_count", strconv.Itoa(v.NullCount)}, {"outlier_count", strconv.Itoa(v.OutlierCount)}, {"min", v.Min}, {"mean", v.Mean}, {"max", v.Max}, {"sum", v.Sum}} {
		_ = w.Write(p[:])
	}
	w.Flush()
	lo, _ := new(big.Rat).SetString(v.Min)
	hi, _ := new(big.Rat).SetString(v.Max)
	if lo.Sign() > 0 {
		lo.SetInt64(0)
	}
	if hi.Sign() < 0 {
		hi.SetInt64(0)
	}
	scale := func(n *big.Rat) int {
		if hi.Cmp(lo) == 0 {
			return 80
		}
		d := new(big.Rat).Sub(n, lo)
		d.Quo(d, new(big.Rat).Sub(hi, lo))
		d.Mul(d, big.NewRat(300, 1))
		return 80 + int(new(big.Int).Quo(d.Num(), d.Denom()).Int64())
	}
	zero := scale(new(big.Rat))
	chart.WriteString(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 420 130" role="img"><title>Numeric summary</title>`)
	for i, p := range [][2]string{{"min", v.Min}, {"mean", v.Mean}, {"max", v.Max}} {
		val, _ := new(big.Rat).SetString(p[1])
		pos := scale(val)
		y := 12 + 36*i
		fmt.Fprintf(&chart, `<text x="4" y="%d">%s</text><rect x="%d" y="%d" width="%d" height="20" fill="#34629c"><title>%s</title></rect>`, y+16, p[0], min(pos, zero), y, max(pos, zero)-min(pos, zero), p[1])
	}
	chart.WriteString("</svg>")
	return table.Bytes(), chart.Bytes()
}

func (s *runStep) recordAnalysisJob(ctx context.Context, c providers.ToolCall, job hands.JobReceipt, raw json.RawMessage) (json.RawMessage, error) {
	if s.session.AgentID != analystSpecialist || c.Name != "run_skill_script" {
		return raw, nil
	}
	_, bundle := s.profile.SkillBundle(analyticSkill)
	if s.analysisSource == "" || job.ID == "" || job.Status != hands.JobSucceeded || job.Skill != analyticSkill || job.Path != analyticScript || job.Lane != hands.WorkerLane || job.BundleDigest != bundle || job.SourceHash != hands.BundleScriptFingerprint(bundle, analyticScript) {
		return nil, api.ErrForbidden
	}
	values, err := validateNumbers(raw, s.analysisSource)
	if err != nil {
		return nil, err
	}
	var in specialistWork
	if json.Unmarshal([]byte(s.in.Text), &in) != nil || len(in.Artifacts) != 1 {
		return nil, api.ErrInvalid
	}
	var query analyticQuery
	if json.Unmarshal(in.Constraints, &query) != nil {
		return nil, api.ErrInvalid
	}
	active, err := s.specialistReportContext(ctx)
	if err != nil {
		return nil, err
	}
	table, svg := analysisArtifacts(values)
	put := func(mime string, data []byte) (artifacts.Reference, error) {
		ref, err := s.h.cfg.Artifacts.Put(active, s.run.Owner, s.run.ParentSessionID, mime, data)
		if err != nil && !errors.Is(err, api.ErrForbidden) && !errors.Is(err, api.ErrInvalid) && !errors.Is(err, store.ErrStaleLeaseFence) && active.Err() == nil {
			// A temporary store failure can retry publication using the durable
			// job result and the same content-addressed artifact IDs.
			return ref, fmt.Errorf("%w: publish analysis artifact: %w", errCheckpointIO, err)
		}
		return ref, err
	}
	ref, err := put("text/csv", table)
	if err != nil {
		return nil, err
	}
	chart, err := put("image/svg+xml", svg)
	if err != nil {
		return nil, err
	}
	jobHash := sha256.Sum256([]byte(job.ID))
	s.c.Analysis = &analysisReceipt{analysisNumbers: values, Query: query, Dataset: in.Artifacts[0], Bundle: bundle, JobHash: hex.EncodeToString(jobHash[:]), TableURI: ref.URI, ChartURI: chart.URI}
	return json.Marshal(s.c.Analysis)
}
