package hands

import (
	"bytes"
	"strconv"

	wire "github.com/lamp-agent/lampos/api/hands"
)

// The in-container supervisor reports the child's exit status and itself exits
// successfully. Docker CLI failures also use nonzero exit codes, including 1,
// and cannot by themselves confirm that a sandbox command failed.
const completionPrefix = "\nLAMP-EXIT:"
const completionSize = len(completionPrefix) + 4

type execDiagnostic struct {
	prefix sink
	tail   []byte
	total  int64
}

func (d *execDiagnostic) Write(p []byte) (int, error) {
	d.total += int64(len(p))
	if len(p) >= completionSize {
		d.tail = append(d.tail[:0], p[len(p)-completionSize:]...)
	} else {
		start := max(0, len(d.tail)+len(p)-completionSize)
		d.tail = append(d.tail[:0], d.tail[start:]...)
		d.tail = append(d.tail, p...)
	}
	return d.prefix.Write(p)
}

func (d *execDiagnostic) result(out *sink, cliExit int) (wire.Result, error) {
	if cliExit != 0 || len(d.tail) != completionSize || !bytes.HasPrefix(d.tail, []byte(completionPrefix)) || d.tail[completionSize-1] != '\n' {
		return wire.Result{}, ErrUnavailable
	}
	code, err := strconv.ParseUint(string(d.tail[len(completionPrefix):completionSize-1]), 10, 8)
	if err != nil {
		return wire.Result{}, ErrUnavailable
	}
	n := min(int64(out.limit), d.total-int64(completionSize))
	return wire.Result{
		ExitCode: int(code), Stdout: out.data.String(), Stderr: string(d.prefix.data.Bytes()[:n]),
		Truncated: out.clipped || d.total-int64(completionSize) > int64(out.limit),
	}, nil
}
