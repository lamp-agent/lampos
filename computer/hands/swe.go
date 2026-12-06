package hands

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

//go:embed swe_guest.py
var sweGuest string

type sweImage struct {
	wire.SWERef
	ImageID      string `json:"image_id"`
	TestPatchSHA string `json:"test_patch_sha256"`
}

const sweLayout = "readonly-tmpfs-v1"

func (d *Docker) checkSWEImages(ctx context.Context) error {
	for batch := range slices.Chunk(slices.Collect(maps.Values(d.swe)), 100) {
		if err := d.checkSWEImageBatch(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

func (d *Docker) checkSWEImageBatch(ctx context.Context, images []sweImage) error {
	const format = `{{.Id}} {{if .Config.Volumes}}{{len .Config.Volumes}}{{else}}0{{end}} {{index .Config.Labels "io.lamp.swe.layout"}} {{index .Config.Labels "io.lamp.swe.base-commit"}}`
	args := []string{"image", "inspect", "--format", format}
	lines := make([]string, 0, len(images))
	for _, image := range images {
		args = append(args, image.ImageID)
		lines = append(lines, image.ImageID+" 0 "+sweLayout+" "+image.BaseCommit)
	}
	reports, err := d.ctl(ctx, args...)
	if err != nil {
		return err
	}
	if reports != strings.Join(lines, "\n") {
		return fmt.Errorf("%w: SWE instance image does not declare the approved base commit and private tmpfs layout", api.ErrForbidden)
	}
	return nil
}

var sweHash = regexp.MustCompile(`^[a-f0-9]{64}$`)

func loadSWEImages(path string) (map[string]sweImage, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > 4<<20 {
		return nil, api.ErrInvalid
	}
	var entries []sweImage
	dec := json.NewDecoder(io.LimitReader(f, 4<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&entries) != nil || dec.Decode(new(any)) != io.EOF || len(entries) == 0 || len(entries) > 4096 {
		return nil, api.ErrInvalid
	}
	m := map[string]sweImage{}
	for _, v := range entries {
		if !v.Valid() || !strings.HasPrefix(v.ImageID, "sha256:") || !sweHash.MatchString(strings.TrimPrefix(v.ImageID, "sha256:")) || !sweHash.MatchString(v.TestPatchSHA) || m[v.InstanceID].ImageID != "" {
			return nil, api.ErrInvalid
		}
		m[v.InstanceID] = v
	}
	return m, nil
}
func (s *Service) sweOperation(ctx context.Context, o api.Scope, q wire.SWERequest) (wire.SWEResult, error) {
	var out wire.SWEResult
	if err := q.Validate(); err != nil {
		return out, err
	}
	backend, ok := s.driver.(*Docker)
	if !ok {
		return out, ErrUnavailable
	}
	ctx, cancel, err := s.deadline(ctx, 0)
	if err != nil {
		return out, err
	}
	defer cancel()
	sandbox, unlock, err := s.acquireEval(ctx, o, q.SessionID, q.RunID, useEval)
	if err != nil {
		return out, err
	}
	defer unlock()
	if sandbox.swe != q.SWERef {
		return out, api.ErrForbidden
	}
	return localResult(ctx, s.local, "swe", func(ctx context.Context) (wire.SWEResult, error) { return backend.runSWE(ctx, q) })
}

// Every operation gets a new container from the approved immutable image.
// Only the normalized Git diff crosses from the candidate to verification.
func (d *Docker) runSWE(ctx context.Context, q wire.SWERequest) (wire.SWEResult, error) {
	var out wire.SWEResult
	image, ok := d.swe[q.InstanceID]
	if !ok || image.SWERef != q.SWERef {
		return out, api.ErrForbidden
	}
	if q.Oracle != nil {
		sum := sha256.Sum256([]byte(q.Oracle.TestPatch))
		if hex.EncodeToString(sum[:]) != image.TestPatchSHA {
			return out, api.ErrForbidden
		}
	}
	if err := d.checkSWEImageBatch(ctx, []sweImage{image}); err != nil {
		return out, err
	}
	input, err := json.Marshal(q)
	if err != nil {
		return out, err
	}
	name := "lamp-swe-" + freshID()
	// Use --rm plus an explicit bounded stop on timeout, cancellation, or CLI loss.
	// The guest's own monotonic deadline also stops a container if computerd dies.
	capSeconds := uint64(60)
	if deadline, ok := ctx.Deadline(); ok {
		capSeconds = uint64(max(1, time.Until(deadline).Seconds()+1))
	}
	s := d.cfg.Envelope
	mem := fmt.Sprintf("%dm", s.MemoryMB)
	tmp := fmt.Sprintf("/tmp:rw,exec,nosuid,nodev,size=%dm,mode=0700,uid=1000,gid=1000", s.DiskQuotaMB)
	diskBytes := strconv.FormatInt(int64(s.DiskQuotaMB)<<20, 10)
	id, err := d.ctl(ctx, "create", "--pull=never", "--rm", "--name", name, "--interactive",
		"--network=none", "--ipc=none", "--read-only", "--tmpfs", tmp, "--cap-drop=ALL", "--security-opt=no-new-privileges",
		"--user=1000:1000", "--pids-limit", strconv.Itoa(s.PIDsMax), "--memory", mem, "--memory-swap", mem,
		"--cpus", strconv.FormatFloat(float64(s.CPUMilli)/1000, 'f', -1, 64), "--ulimit", "fsize=67108864:67108864",
		"--log-driver=none", "--workdir=/", "--env=HOME=/tmp", "--env=GIT_OPTIONAL_LOCKS=0",
		"--env=LAMP_SWE_QUOTA_BYTES="+diskBytes, "--entrypoint=/usr/bin/timeout",
		image.ImageID, "-k", "3", strconv.FormatUint(capSeconds, 10), "python3", "-I", "-c", sweGuest)
	if err != nil {
		return out, err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		_, _ = d.ctl(cleanup, "rm", "-fv", id)
	}()
	res, err := d.command(ctx, input, wire.MaxReplyBytes, "start", "-ai", id)
	if err != nil {
		return out, err
	}
	if res.ExitCode != 0 || res.Truncated {
		return out, errors.New("SWE instance environment or test harness failed")
	}
	if err = json.Unmarshal([]byte(res.Stdout), &out); err != nil {
		return out, ErrUnavailable
	}
	return out, nil
}
