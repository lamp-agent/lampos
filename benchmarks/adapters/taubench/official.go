package taubench

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/lamp-agent/lampos/eval"
)

//go:embed official.py
var bridge string

func command(ctx context.Context, op, dir string, args ...string) (*exec.Cmd, error) {
	if dir == "" {
		return nil, errors.New("official tau environment requires the loaded dataset directory")
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	python := os.Getenv("LAMP_TAU_PYTHON")
	if python == "" {
		python, err = exec.LookPath("python3")
		if err != nil {
			python, err = exec.LookPath("python")
		}
		if err != nil {
			return nil, errors.New("official tau dataset requires Python 3.9+")
		}
	}
	cmd := exec.CommandContext(ctx, python, append([]string{"-I", "-B", "-c", bridge, op, root}, args...)...)
	cmd.WaitDelay = 2 * time.Second
	return cmd, nil
}
func loadOfficial(ctx context.Context, dir string) ([]eval.Case, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	cmd, err := command(ctx, "index", dir)
	if err != nil {
		return nil, err
	}
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	const bound = 32 << 20
	b, readErr := io.ReadAll(io.LimitReader(pipe, bound+1))
	if len(b) > bound || readErr != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if waitErr != nil || readErr != nil {
		return nil, fmt.Errorf("could not read the pinned Sierra tau-bench test split and toolset: %w", errors.Join(waitErr, readErr))
	}
	var cases []eval.Case
	if err = json.Unmarshal(b, &cases); err != nil || len(cases) == 0 {
		return nil, errors.New("invalid official tau dataset export")
	}
	return cases, nil
}

type officialEnv struct {
	cmd    *exec.Cmd
	input  io.WriteCloser
	output *bufio.Scanner
	cancel context.CancelFunc
	policy string
}

func openOfficial(ctx context.Context, dir string, in input) (*officialEnv, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	cmd, err := command(ctx, "episode", dir, in.Domain, in.StateRevision)
	if err != nil {
		cancel()
		return nil, err
	}
	input, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		input.Close()
		cancel()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		input.Close()
		cancel()
		return nil, err
	}
	e := &officialEnv{cmd: cmd, input: input, output: bufio.NewScanner(output), cancel: cancel}
	e.output.Buffer(make([]byte, 16384), 2<<20)
	var m struct {
		Policy string
		Tools  json.RawMessage
	}
	if err = e.read(&m); err != nil {
		cancel()
		e.Close()
		return nil, err
	}
	e.policy = m.Policy + "\nTools: " + string(m.Tools)
	return e, nil
}
func (e *officialEnv) read(v any) error {
	if !e.output.Scan() {
		if err := e.output.Err(); err != nil {
			return err
		}
		return errors.New("official tau environment stopped before sending a receipt")
	}
	return json.Unmarshal(e.output.Bytes(), v)
}
func (e *officialEnv) Instructions() string { return e.policy }
func (e *officialEnv) Act(a action) (string, error) {
	if err := json.NewEncoder(e.input).Encode(map[string]any{"action": a}); err != nil {
		return "", err
	}
	var r struct{ Observation string }
	err := e.read(&r)
	return r.Observation, err
}
func (e *officialEnv) Finish() (string, error) {
	if err := json.NewEncoder(e.input).Encode(map[string]string{"op": "finish"}); err != nil {
		return "", err
	}
	var r struct{ Hash string }
	err := e.read(&r)
	return r.Hash, err
}
func (e *officialEnv) Close() error { defer e.cancel(); e.input.Close(); return e.cmd.Wait() }
