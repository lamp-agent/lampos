package hands

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

type BundleSource interface {
	OpenBundle(context.Context, string) (io.ReadCloser, error)
}

// verifiedArchive checks the entire object before any byte reaches a standalone
// Docker guest. Only regular USTAR files in the portable skill layout pass.
func verifiedArchive(ctx context.Context, q wire.RunRequest, src BundleSource) ([]byte, error) {
	if src == nil {
		return nil, ErrUnavailable
	}
	body, err := src.OpenBundle(ctx, q.BundleDigest)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(body, skillbundle.MaxCompressed+1))
	if err := errors.Join(readErr, body.Close()); err != nil {
		return nil, err
	}
	if len(data) > skillbundle.MaxCompressed {
		return nil, api.ErrInvalid
	}
	found := false
	name, err := skillbundle.ReadManifest(ctx, q.BundleDigest, bytes.NewReader(data), func(path string, _ int64, r io.Reader) error {
		found = found || path == q.Path
		_, err := io.Copy(io.Discard, r)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !found || name != q.Skill {
		return nil, api.ErrForbidden
	}
	return data, nil
}

const dockerSkillRoot = "/opt/lamp/skills/"

// The cache is owned by root. Check that the selected path is an installed
// regular file on cache hits as well as on the first verified download.
const probeArchive = `set -eu
test -f "$1/.ready" || exit 1
test -f "$1/$2" || exit 42
cat -- "$1/.ready"`

// This command runs only on the immutable, label-checked container as root.
// Positional arguments hold the validated digest and skill name. The injected
// bytes have already passed the shared archive parser and SHA-256 verification.
const installArchive = `set -eu
root=/opt/lamp/skills
dest="$root/$1"
stage=$(mktemp -d "$root/.staging.XXXXXXXX")
trap 'if test -d "$stage"; then chmod -R u+w "$stage"; rm -rf -- "$stage"; fi' EXIT
tar -xzf - --no-same-owner -C "$stage"
printf '%s\n' "$2" > "$stage/.ready"
chmod 0444 "$stage/.ready"
find "$stage" -type d -exec chmod 0555 {} +
if ! mv -Tn -- "$stage" "$dest"; then exit 1; fi
test "$(cat "$dest/.ready")" = "$2"`

func (d *Docker) RunBundle(ctx context.Context, r Resource, q wire.RunRequest, src BundleSource) (wire.Result, error) {
	// A standalone CLI container lacks guestd's private replay channel.
	// Never launch a workflow as a general-purpose script.
	if q.BrowserWorkflow {
		return wire.Result{}, BeforeDispatch(api.ErrForbidden)
	}
	if err := validateRun(&q); err != nil {
		return wire.Result{}, err
	}
	info, ok, err := d.inspect(ctx, r)
	if err != nil || !ok || !info.State.Running || info.State.Paused {
		return wire.Result{}, BeforeDispatch(errors.Join(ErrUnavailable, err))
	}
	hash := strings.TrimPrefix(q.BundleDigest, "sha256:")
	base := dockerSkillRoot + hash
	probe, err := d.command(ctx, nil, 128, "exec", "--user", "1000:1000", info.ID, "sh", "-c", probeArchive, "lamp-probe-bundle", base, q.Path)
	if err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	switch {
	case probe.ExitCode == 42:
		return wire.Result{}, api.ErrForbidden
	case probe.ExitCode != 0:
		data, err := verifiedArchive(ctx, q, src)
		if err != nil {
			return wire.Result{}, BeforeDispatch(err)
		}
		result, err := d.command(ctx, data, 256, "exec", "-i", "--user", "0:0", "--workdir", "/", info.ID, "sh", "-c", installArchive, "lamp-install-bundle", hash, q.Skill)
		if err != nil || result.ExitCode != 0 {
			return wire.Result{}, BeforeDispatch(errors.Join(ErrUnavailable, err))
		}
	case probe.Truncated || strings.TrimSpace(probe.Stdout) != q.Skill:
		return wire.Result{}, api.ErrForbidden
	}
	keys := make([]string, 0, len(q.Env))
	for k := range q.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	argv := []string{"env", "PYTHONPATH=" + Workspace + "/env/python"}
	for _, k := range keys {
		argv = append(argv, k+"="+q.Env[k])
	}
	argv = append(argv, wire.ScriptLanguage(q.Path), base+"/"+q.Path)
	return d.executeScoped(ctx, r, q.Stdin, 64<<10, executionScope{session: q.SessionID, kind: q.SessionKind, title: q.SessionTitle, agent: q.AgentID, version: q.AgentVersion}, append(argv, q.Args...))
}
