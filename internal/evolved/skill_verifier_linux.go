//go:build linux

package evolved

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"reflect"
	"syscall"
	"time"

	"github.com/lamp-agent/lampos/evolution/mutator"
)

const skillPython = "/usr/bin/python3"

func configuredSkillVerifier(ctx context.Context) func(context.Context, string, []mutator.SkillTestCase) error {
	probe := mutator.SkillTestCase{Input: []byte("null"), ExpectedOutput: []byte("null")}
	if err := verifySkillCase(ctx, "print(input())\n", probe); err != nil {
		return nil
	}
	return verifySkill
}

func verifySkill(parent context.Context, script string, cases []mutator.SkillTestCase) error {
	if len(cases) < 2 || len(cases) > 16 || mutator.LintSkillScript(script) != nil {
		return errors.New("invalid skill verification request")
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	for i, pair := range cases {
		if err := verifySkillCase(ctx, script, pair); err != nil {
			return fmt.Errorf("verify skill case %d: %w", i+1, err)
		}
	}
	return nil
}

func verifySkillCase(parent context.Context, script string, pair mutator.SkillTestCase) error {
	if len(pair.Input) > 8<<10 || len(pair.ExpectedOutput) > 8<<10 {
		return errors.New("skill fixture exceeds input bounds")
	}
	if _, err := decodeSkillJSON(pair.Input); err != nil {
		return err
	}
	expected, err := decodeSkillJSON(pair.ExpectedOutput)
	if err != nil {
		return err
	}
	source, delivery, err := os.Pipe()
	if err != nil {
		return errors.New("open isolated Python worker source pipe")
	}
	defer source.Close()
	defer delivery.Close()
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, skillPython, "-I", "-S", "-B", "-c", skillPythonWorker)
	cmd.Dir = "/"
	cmd.Env = []string{"LANG=C.UTF-8", "LC_ALL=C.UTF-8", "TZ=UTC"}
	cmd.ExtraFiles = []*os.File{source}
	cmd.Stdin = bytes.NewReader(pair.Input)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNET | syscall.CLONE_NEWPID | syscall.CLONE_NEWNS | syscall.CLONE_NEWIPC | syscall.CLONE_NEWUTS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Geteuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getegid(), Size: 1}},
		Pdeathsig:   syscall.SIGKILL,
	}
	var stdout skillOutput
	cmd.Stdout = &stdout
	cmd.WaitDelay = 250 * time.Millisecond
	if err := cmd.Start(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("start isolated Python worker: %w", err)
	}
	source.Close()
	delivered := make(chan error, 1)
	go func() {
		_, err := io.WriteString(delivery, script)
		delivered <- errors.Join(err, delivery.Close())
	}()
	workerErr := cmd.Wait()
	if deliveryErr := <-delivered; workerErr != nil || deliveryErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// The verifier emits no raw output, source or fixture contents into
		// candidate diagnostics or worker logs.
		return errors.New("isolated Python worker failed")
	}
	got, err := decodeSkillJSON(stdout.Bytes())
	if err != nil || !reflect.DeepEqual(got, expected) {
		return errors.New("skill stdout differs from expected JSON")
	}
	return nil
}

type skillOutput struct{ bytes.Buffer }

func (b *skillOutput) Write(p []byte) (int, error) {
	if b.Len()+len(p) > 64<<10 {
		return 0, errors.New("skill output exceeds verification limit")
	}
	return b.Buffer.Write(p)
}

// The trusted launcher loads only deployment-owned libraries before installing
// a default-deny syscall filter. Candidate execution receives only in-memory
// stdin and the process output pipes. Any bootstrap failure aborts execution.
const skillPythonWorker = `
import _strptime, ast, ctypes, resource, termios
import json, sys, re, math, statistics, datetime, collections, itertools
import functools, decimal, fractions, csv, io, hashlib, base64, unicodedata
import string, textwrap

resource.setrlimit(resource.RLIMIT_AS, (256 << 20, 256 << 20))
resource.setrlimit(resource.RLIMIT_CPU, (1, 1))
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
resource.setrlimit(resource.RLIMIT_NPROC, (0, 0))
with io.open(3, 'r', encoding='utf-8', newline='') as received:
    source = received.read((16 << 10) + 1)
if len(source.encode('utf-8')) > 16 << 10:
    raise SystemExit(1)

seccomp = ctypes.CDLL('libseccomp.so.2', use_errno=True)
seccomp.seccomp_init.argtypes = [ctypes.c_uint32]
seccomp.seccomp_init.restype = ctypes.c_void_p
seccomp.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
seccomp.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
seccomp.seccomp_load.argtypes = [ctypes.c_void_p]
seccomp.seccomp_release.argtypes = [ctypes.c_void_p]
class SyscallArgument(ctypes.Structure):
    _fields_ = [('arg', ctypes.c_uint), ('op', ctypes.c_int),
                ('datum_a', ctypes.c_uint64), ('datum_b', ctypes.c_uint64)]
seccomp.seccomp_rule_add_array.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int,
                                          ctypes.c_uint, ctypes.POINTER(SyscallArgument)]
kill_process, allow = 0x80000000, 0x7fff0000
policy = seccomp.seccomp_init(kill_process)
if not policy:
    raise SystemExit(1)
for call in (
    b'read', b'write', b'writev', b'close', b'exit', b'exit_group', b'brk', b'mmap',
    b'mremap', b'mprotect', b'munmap', b'madvise', b'futex', b'rt_sigreturn',
    b'rt_sigaction', b'rt_sigprocmask', b'sigaltstack', b'clock_gettime',
    b'fstat', b'newfstatat', b'statx', b'lseek', b'pread64', b'getrandom', b'rseq',
    b'fcntl', b'prlimit64', b'getpid', b'gettid', b'getuid', b'geteuid', b'getgid',
    b'getegid', b'sched_yield', b'sched_getaffinity', b'sysinfo', b'uname',
    b'tgkill', b'restart_syscall',
):
    number = seccomp.seccomp_syscall_resolve_name(call)
    if number >= 0 and seccomp.seccomp_rule_add(policy, allow, number, 0) != 0:
        raise SystemExit(1)
# Python's input() checks whether the stdio descriptors are terminals.
less_or_equal, equal = 3, 4
terminal_check = (SyscallArgument * 2)(SyscallArgument(0, less_or_equal, 2, 0),
                                       SyscallArgument(1, equal, termios.TCGETS, 0))
ioctl = seccomp.seccomp_syscall_resolve_name(b'ioctl')
if ioctl < 0 or seccomp.seccomp_rule_add_array(policy, allow, ioctl, 2, terminal_check) != 0:
    raise SystemExit(1)
if seccomp.seccomp_load(policy) != 0:
    raise SystemExit(1)
seccomp.seccomp_release(policy)

tree = ast.parse(source, filename='<skill>', mode='exec')
for node in ast.walk(tree):
    if isinstance(node, ast.Attribute) and not isinstance(node.ctx, ast.Load):
        raise SystemExit(1)
code = compile(tree, '<skill>', 'exec')
exec(code, {'__name__': '__main__'})
`
