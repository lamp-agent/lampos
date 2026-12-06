package skills

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

type versionJobs struct {
	fakeSandbox
	script ScriptRequest
	job    hands.JobReceipt
	polls  int
}

func (e *versionJobs) StartSkillJob(_ context.Context, _ api.Scope, _, _ string, script ScriptRequest) (hands.JobReceipt, error) {
	e.script = script
	e.job = hands.JobReceipt{ID: "job", Status: hands.JobRunning, Action: "script", Lane: hands.WorkerLane, Skill: script.Skill, Path: script.Path,
		BundleDigest: script.BundleDigest, SourceHash: hands.BundleScriptFingerprint(script.BundleDigest, script.Path)}
	return e.job, nil
}
func (e *versionJobs) GetSkillJob(context.Context, api.Scope, string, string) (hands.JobReceipt, error) {
	e.polls++
	return e.job, nil
}

func TestPinnedScriptJobSurvivesRegistryReplacement(t *testing.T) {
	ctx := context.Background()
	owned := api.Scope{TenantID: "owner", UserID: "user"}
	jobs, store := &versionJobs{}, skillbundle.NewMemory()
	packages := map[string]map[string]string{"chart": {"SKILL.md": "---\nname: chart\ndescription: Render chart\n---\nUse the renderer.", "scripts/render.py": "print('old')\r\n"}}
	reg, err := NewMemoryWithStore(ctx, packages, jobs, store)
	if err != nil {
		t.Fatal(err)
	}
	grants := []string{"chart"}
	call := providers.ToolCall{Name: "run_skill_script", Arguments: `{"skill":"chart","script":"scripts/render.py"}`}
	pinned, err := reg.ScriptDigest(ctx, grants, call)
	if err != nil {
		t.Fatal(err)
	}
	// A replacement worker reloads the new catalog; only the shared object
	// store and the durable dispatch intent carry the old version across.
	delete(packages["chart"], "scripts/render.py")
	packages["chart"]["scripts/replacement.py"] = "print('new')\n"
	next, err := NewMemoryWithStore(ctx, packages, jobs, store)
	if err != nil {
		t.Fatal(err)
	}
	claim := WithScriptVersion(ctx, pinned)
	job, err := next.StartJob(claim, owned, "session", "operation", grants, call)
	if err != nil || jobs.script.BundleDigest != pinned || jobs.script.Source != "print('old')\n" {
		t.Fatal(job, err, jobs.script)
	}
	if _, err = next.PollJob(claim, owned, "session", "job", nil, call); !errors.Is(err, api.ErrForbidden) || jobs.polls != 0 {
		t.Fatal("revoked grant reached executor", err, jobs.polls)
	}
	jobs.job.Result = &hands.Result{Stdout: `{"done":true}`}
	jobs.job.Status = hands.JobSucceeded
	if _, err = next.PollJob(claim, owned, "session", "job", grants, call); err != nil {
		t.Fatal(err)
	}
	jobs.job.BundleDigest = ""
	if _, err = next.PollJob(claim, owned, "session", "job", grants, call); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted receipt with missing digest", err)
	}
	if _, err = reg.PollJob(ctx, owned, "session", "job", grants, call); !errors.Is(err, api.ErrConflict) {
		t.Fatal("unversioned poll accepted a receipt with missing digest", err)
	}
}

func TestSkillJobChecksSourceAndSanitizesOutput(t *testing.T) {
	q := ScriptRequest{Skill: "chart", Path: "scripts/render.py", Source: sampleSource, BundleDigest: skillbundle.Digest([]byte("release A")), Sandbox: "headless"}
	receipt := hands.JobReceipt{
		ID: "job", Status: hands.JobSucceeded, Lane: hands.WorkerLane, Action: "script", Skill: q.Skill, Path: q.Path, BundleDigest: q.BundleDigest, SourceHash: hands.BundleScriptFingerprint(q.BundleDigest, q.Path),
	}
	message, _ := json.Marshal(map[string]string{"source": q.Source})
	for _, tc := range []struct {
		name, status, stdout string
		truncated            bool
		wantErr              bool
	}{
		{"completed", hands.JobSucceeded, `{"ok":true}`, false, false},
		{"echoed source", hands.JobSucceeded, string(message), false, true},
		{"truncated", hands.JobSucceeded, `"partial"`, true, true},
		{"failed", hands.JobFailed, q.Source, false, false},
		{"still running", hands.JobRunning, q.Source, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := receipt
			r.Status = tc.status
			r.Result = &hands.Result{Stdout: tc.stdout, Stderr: q.Source, Truncated: tc.truncated}
			got, err := checkedJob(q, r)
			if (err != nil) != tc.wantErr {
				t.Fatal(got, err)
			}
			if err != nil || r.Status != hands.JobSucceeded {
				if got.Result != nil {
					t.Fatal("incomplete or invalid job disclosed output")
				}
				return
			}
			if got.Result == nil || got.Result.Stderr != "" || got.Result.Stdout != tc.stdout {
				t.Fatal("unexpected sanitized result")
			}
		})
	}
	changed := q
	changed.BundleDigest = skillbundle.Digest([]byte("release B"))
	if _, err := checkedJob(changed, receipt); !errors.Is(err, api.ErrConflict) {
		t.Fatal("receipt matched a redeployed script", err)
	}
}
