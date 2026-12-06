package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"github.com/lamp-agent/lampos/pkg/identity"
)

const workspaceProof = `from pathlib import Path
import json, os, stat, sys
action, me, first, second, marker = sys.argv[1:]
root = Path('/home/lamp/workspace')
cwd = root / 'sessions' / me
assert Path.cwd() == cwd, str(Path.cwd())
script = Path(__file__).resolve()
assert stat.S_IMODE(script.stat().st_mode) == 0o555
assert stat.S_IMODE(script.parents[1].stat().st_mode) == 0o555
assert (script.parents[1] / '.ready').exists()
assert b'\r' not in script.read_bytes()
assert (script.parents[1] / 'references' / 'tag.txt').read_bytes() == b'phase8\r\n'
assert os.environ['LAMP_SKILL_STAGE'] == action
assert os.environ['LAMP_AGENT_ID'] == 'dot-default' and os.environ['LAMP_AGENT_VERSION'] == '1'
assert Path(os.environ['LAMP_AGENT_DIR']) == root / 'agents' / 'dot-default'
assert Path(os.environ['LAMP_AGENT_DIR']).is_dir()
first_dir, second_dir = [root / 'sessions' / id for id in (first, second)]
assets = [root / d / 'phase8-evidence' for d in ('shared', 'env', 'browser-profile')]
if action.startswith('write-'):
    Path('result.json').write_text(json.dumps(marker + ':' + me))
    if action == 'write-a':
        for asset in assets:
            asset.write_text(marker)
elif action == 'read' or action == 'purged':
    for asset in assets:
        assert asset.read_text() == marker, str(asset)
    entries = {e['session_id']: e for e in json.loads((root/'sessions'/'index.json').read_text())}
    assert entries[second]['session_kind'] == 'TASK_SUBSESSION' and entries[second]['title'] == 'phase8-B'
    assert json.loads((second_dir/'result.json').read_text()) == marker + ':' + second
    if action == 'read':
        assert json.loads((first_dir/'result.json').read_text()) == marker + ':' + first
        assert entries[first]['title'] == 'phase8-A'
    else:
        assert not first_dir.exists() and first not in entries
elif action == 'clean':
    assert all(not p.exists() for p in assets) and not first_dir.exists() and not second_dir.exists()
else:
    raise ValueError('unknown fixture action')
print(json.dumps({'ok': True, 'cwd': str(cwd)}))
`

func publishProof(ctx context.Context) (any, error) {
	client, err := s3.New(s3.Config{Endpoint: env("S3_URL"), Bucket: env("BUCKET"), AccessKey: os.Getenv("LAMP_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_S3_SECRET_KEY")})
	if err != nil {
		return nil, err
	}
	input := map[string]string{"SKILL.md": "---\nname: " + skill + "\ndescription: Disposable acceptance fixture\n---\nRun each declared proof.", "scripts/proof.py": workerScript,
		"scripts/workspace.py": strings.ReplaceAll(workspaceProof, "\n", "\r\n"), "references/tag.txt": "phase8\r\n"}
	publish := func() (string, error) {
		b, err := bundler.Build(ctx, skill, input)
		if err != nil {
			return "", err
		}
		key, err := skillbundle.ObjectKey(b.Digest)
		if err != nil {
			return "", err
		}
		return b.Digest, client.Put(ctx, key, skillbundle.MediaType, b.Data)
	}
	original, err := publish()
	if err != nil {
		return nil, err
	}
	input["scripts/workspace.py"] = "print('alternate archive')\n"
	alternate, err := publish()
	if err != nil {
		return nil, err
	}
	return map[string]string{"digest": original, "alternate_digest": alternate}, nil
}

func (f fixture) maintenance(ctx context.Context, action string) error {
	scope := wire.PurgeWorkspaceScope
	if action == "reset" {
		scope = wire.ResetComputerScope
	}
	auth, err := identity.LoadAuthority(identity.Gateway)
	if err != nil {
		return err
	}
	client, err := wire.NewSignedClient(f.origin, func(ctx context.Context, owner api.Scope, session string, h http.Header) error {
		ticket, err := auth.MintUserControl(owner, f.Session, f.AgentID, f.AgentVersion, []string{scope})
		if err != nil {
			return err
		}
		workload, err := auth.MintWorkload(identity.Computerd)
		if err != nil {
			return err
		}
		h.Set("Authorization", "Bearer "+workload)
		h.Set(identity.PassportHeader, ticket)
		h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(f.Session)))
		return nil
	}, nil)
	if err != nil {
		return err
	}
	if action == "reset" {
		return client.ResetComputer(ctx, f.Owner, "phase8-reset")
	}
	return client.PurgeWorkspace(ctx, f.Owner, f.Session)
}

func (f fixture) phase8(ctx context.Context, phase string) (any, error) {
	if phase == "publish" {
		return publishProof(ctx)
	}
	action := strings.TrimPrefix(phase, "phase8-")
	if action == "purge" || action == "reset" {
		return map[string]string{"action": action}, f.maintenance(ctx, action)
	}
	scopes := []string{"computer:personal:exec", "tool:run_skill_script", "skill:" + skill, wire.SkillBundlePermission(wire.PersonalLane, skill, env("BUNDLE"))}
	if action == "wrong" {
		scopes = append(scopes, "computer:ephemeral:exec")
	}
	c, err := f.client(scopes)
	if err != nil {
		return nil, err
	}
	switch action {
	case "acquire", "renew", "release":
		return map[string]string{"action": action}, c.SandboxLease(ctx, f.Owner, action, wire.SandboxLeaseRequest{RunID: f.Run, SessionID: f.Session, Epoch: f.Epoch})
	case "write-a", "write-b", "read", "purged", "clean", "wrong":
	default:
		return nil, errors.New("unknown Phase 8 acceptance action")
	}
	q := wire.RunRequest{AgentID: f.AgentID, AgentVersion: f.AgentVersion, Lane: wire.PersonalLane, Skill: skill, Path: "scripts/workspace.py", BundleDigest: env("BUNDLE"), SessionID: f.Session, SessionKind: "TASK_SUBSESSION", SessionTitle: env("TITLE"),
		Args: []string{action, f.Session, env("SESSION_A"), env("SESSION_B"), f.payload}, Env: map[string]string{"LAMP_SKILL_STAGE": action}}
	if action == "wrong" {
		other := f.Owner
		other.UserID += "-other"
		substituted := q
		substituted.BundleDigest = env("ALTERNATE_BUNDLE")
		switched := q
		switched.Lane = wire.WorkerLane
		for _, proof := range []struct {
			kind  string
			owner api.Scope
			q     wire.RunRequest
		}{{"owner", other, q}, {"archive", f.Owner, substituted}, {"lane", f.Owner, switched}} {
			_, err := c.Run(ctx, proof.owner, proof.q)
			var response wire.StatusError
			if !errors.As(err, &response) || response.Code != http.StatusForbidden {
				return nil, fmt.Errorf("expected HTTP 403 for mismatched %s: %v", proof.kind, err)
			}
		}
		return map[string]int{"owner": 403, "archive": 403, "lane": 403}, nil
	}
	result, err := c.Run(ctx, f.Owner, q)
	if err != nil {
		return nil, err
	}
	var proof struct {
		OK  bool
		Cwd string
	}
	if result.ExitCode != 0 || result.Truncated || json.Unmarshal([]byte(result.Stdout), &proof) != nil || !proof.OK || proof.Cwd != "/home/lamp/workspace/sessions/"+f.Session {
		return nil, fmt.Errorf("workspace proof failed (exit %d): %s", result.ExitCode, result.Stderr)
	}
	return proof, nil
}
