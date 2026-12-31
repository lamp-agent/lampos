package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/builtins"
	"github.com/lamp-agent/lampos/harness/engine/internal/specialist"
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
type analysisReceipt struct {
	specialist.Numbers
	Query    analyticQuery `json:"query"`
	Dataset  string        `json:"dataset_artifact_id"`
	Bundle   string        `json:"skill_bundle_digest"`
	JobHash  string        `json:"job_sha256"`
	TableURI string        `json:"table_artifact_uri"`
	ChartURI string        `json:"chart_artifact_uri"`
}

var dbIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z_0-9]{0,62}$`)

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

func (s *runStep) recordAnalysisJob(ctx context.Context, c providers.ToolCall, job hands.JobReceipt, raw json.RawMessage) (json.RawMessage, error) {
	if s.session.AgentID != analystSpecialist || c.Name != "run_skill_script" {
		return raw, nil
	}
	_, bundle := s.profile.SkillBundle(analyticSkill)
	if s.analysisSource == "" || job.ID == "" || job.Status != hands.JobSucceeded || job.Skill != analyticSkill || job.Path != analyticScript || job.Lane != hands.WorkerLane || job.BundleDigest != bundle || job.SourceHash != hands.BundleScriptFingerprint(bundle, analyticScript) {
		return nil, api.ErrForbidden
	}
	values, table, svg, err := specialist.Report(raw, s.analysisSource)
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
	s.c.Analysis = &analysisReceipt{Numbers: values, Query: query, Dataset: in.Artifacts[0], Bundle: bundle, JobHash: hex.EncodeToString(jobHash[:]), TableURI: ref.URI, ChartURI: chart.URI}
	return json.Marshal(s.c.Analysis)
}
