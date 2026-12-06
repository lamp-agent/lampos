package mutator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

func TestLintSkillScript(t *testing.T) {
	for _, script := range []string{
		"import json, re, csv, io, sys\ndata = json.load(sys.stdin)\nrows = list(csv.reader(io.StringIO(data)))\nrx = re.compile(r'\\d+')\nprint(json.dumps([rx.findall(row[0]) for row in rows]))\n",
		"from collections import (\n    Counter as Counts,\n)\nimport json\nprint(json.dumps(Counts(json.loads(input()))))\n",
		"import sys, json\njson.dump(json.load(sys.stdin, parse_float=float), sys.stdout)\n",
		"# A string may contain a code-like value.\nprint('open subprocess eval __subclasses__')\n",
	} {
		if err := LintSkillScript(script); err != nil {
			t.Errorf("rejected pure script %q: %v", script, err)
		}
	}
	for _, script := range []string{
		"import subprocess\n", "import socket as net\n", "import json, os\n",
		"from pathlib import Path\n", "from json.decoder import JSONDecoder\n",
		"from re import *\n", "from sys import stdout\n", "import sys as process\n",
		"print(eval('0'))\n", "print(open('file'))\n", "print(compile('0', 'skill', 'exec'))\n",
		"print(thing.__subclasses__)\n", "print(thing.__globals__)\n", "print(getattr(thing, 'name'))\n",
		"import sys\nsys.path.append('folder')\n", "import sys\nsys.stdin = None\n",
		"import sys\nsys.stdout.write = print\n", "import sys\nsys.stdin, name = values\n",
		"import sys\nsys.stdout.buffer += value\n", "import sys\nsys.stdout.close()\n",
		"import sys\nsys.stdout: str = value\n", "import sys\ncontext = sys\n",
		"print(f'{name}')\n", "# comment\rprint(1)\n", "# coding=latin-1\nprint(1)\n", strings.Repeat(" ", maxSkillScriptBytes) + "print(1)",
	} {
		if err := LintSkillScript(script); err == nil {
			t.Errorf("accepted excluded script %q", script[:min(len(script), 200)])
		}
	}
}

func TestProgrammableProposalVerifiesBeforePublish(t *testing.T) {
	q := seed(t)
	const script = "import json\ndata = json.loads(input())\nprint(json.dumps(sorted(data)))\n"
	spec := skillSpec{
		Name: "sort-values", Description: "Sort values", Guidance: "Sort the supplied values.", Script: script,
		TestCases: []SkillTestCase{
			{Input: json.RawMessage(`[2,1]`), ExpectedOutput: json.RawMessage(`[1,2]`)},
			{Input: json.RawMessage(`[]`), ExpectedOutput: json.RawMessage(`[]`)},
		},
	}
	raw, err := json.Marshal(patch{Skill: &spec})
	if err != nil {
		t.Fatal(err)
	}
	provider := &actor{reply: `{"diagnosis":"Sorting inconsistency.","proposals":[` + string(raw) + `,{"prompt_append":"Sort the output."}]}`}
	cas := skillbundle.NewMemory()
	publisher := &verifiedPublisher{put: cas.PutImmutable}
	service := Service{Bundles: publisher, Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { return provider, nil }}
	for _, scenario := range []struct {
		name, rejection string
		verify          func(context.Context, string, []SkillTestCase) error
	}{
		{name: "missing verifier", rejection: "skill_verifier_unavailable"},
		{name: "fixture mismatch", rejection: "skill_verification_failed", verify: func(context.Context, string, []SkillTestCase) error {
			return errors.New("fixture mismatch")
		}},
		{name: "all pass", verify: func(_ context.Context, source string, cases []SkillTestCase) error {
			if source != script || len(cases) != 2 || string(cases[0].Input) != `[2,1]` || string(cases[1].ExpectedOutput) != `[]` {
				t.Fatal("verified different source or fixtures")
			}
			publisher.verified = true
			return nil
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			service.VerifySkill = scenario.verify
			out, err := service.Synthesize(t.Context(), q)
			if err != nil || len(out.Proposals) != 2 || out.Proposals[0].Rejection != scenario.rejection {
				t.Fatalf("proposal status: %+v, %v", out, err)
			}
			p := out.Proposals[0]
			if scenario.rejection != "" {
				if publisher.writes != 0 || len(p.SkillDigests) != 0 {
					t.Fatal("published an unverified proposal")
				}
				return
			}
			if publisher.writes != 1 || len(p.SkillDigests) != 1 || ValidateProposal(q.Baseline, q.Policy, p) != nil {
				t.Fatal("verified proposal was not sealed")
			}
			object, err := cas.OpenBundle(t.Context(), p.SkillDigests[0])
			if err != nil {
				t.Fatal(err)
			}
			defer object.Close()
			name, err := skillbundle.ReadManifest(t.Context(), p.SkillDigests[0], object, func(path string, _ int64, r io.Reader) error {
				contents, err := io.ReadAll(r)
				if err != nil {
					return err
				}
				if path == programmableScriptPath {
					if string(contents) != script {
						return errors.New("verified source differs from bundled bytes")
					}
				}
				return nil
			})
			if err != nil || name != spec.Name {
				t.Fatalf("verify archive: %q, %v", name, err)
			}
		})
	}
}

type verifiedPublisher struct {
	verified bool
	writes   int
	put      func(context.Context, string, string, []byte) error
}

func (p *verifiedPublisher) PutImmutable(ctx context.Context, key, mime string, data []byte) error {
	p.writes++
	if !p.verified {
		return errors.New("publish began before verification completed")
	}
	return p.put(ctx, key, mime, data)
}
