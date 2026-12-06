package edgeexec

import (
	"context"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/lamp-agent/lampos/api"
	"golang.org/x/sys/windows"
)

func executable(name string) (string, []string, error) {
	sysdir, err := windows.GetSystemDirectory()
	if err != nil {
		return "", nil, err
	}
	windir, err := windows.GetWindowsDirectory()
	if err != nil {
		return "", nil, err
	}
	if strings.HasPrefix(name, "\\") || strings.Contains(name, ":") && !filepath.IsAbs(name) {
		return "", nil, api.ErrForbidden
	}
	if filepath.Ext(name) == "" {
		name += ".exe"
	}
	program, err := resolve(name, []string{sysdir})
	return program, []string{"PATH=" + sysdir, "SystemRoot=" + windir}, err
}

func runnable(name string, _ fs.FileInfo) bool {
	return strings.EqualFold(filepath.Ext(name), ".exe")
}

// CreateProcess takes a cwd pathname. Obtain it from the retained descriptor,
// then pin every directory from the local drive root and disallow replacement
// and reparse changes until CreateProcess has opened the same directory.
func pinDirectory(dir *os.File) (name string, release func(), err error) {
	buf := make([]uint16, 32768)
	n, err := windows.GetFinalPathNameByHandle(windows.Handle(dir.Fd()), &buf[0], uint32(len(buf)), 0)
	if err != nil || n >= uint32(len(buf)) {
		return "", nil, api.ErrForbidden
	}
	name = strings.TrimPrefix(windows.UTF16ToString(buf[:n]), "\\\\?\\")
	vol := filepath.VolumeName(name)
	if len(vol) != 2 || vol[1] != ':' || !filepath.IsAbs(name) {
		return "", nil, api.ErrForbidden
	}
	var pins []*os.File
	release = func() {
		for _, pin := range pins {
			_ = pin.Close()
		}
	}
	defer func() {
		if err != nil {
			for _, pin := range pins {
				_ = pin.Close()
			}
		}
	}()
	path := vol + "\\"
	names := strings.Split(strings.TrimPrefix(name, path), "\\")
	for i := -1; i < len(names); i++ {
		if i >= 0 {
			if names[i] == "" {
				continue
			}
			path = filepath.Join(path, names[i])
		}
		ptr, err := windows.UTF16PtrFromString(path)
		if err != nil {
			return "", nil, err
		}
		handle, err := windows.CreateFile(ptr, windows.FILE_READ_ATTRIBUTES,
			windows.FILE_SHARE_READ, nil, windows.OPEN_EXISTING,
			windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
		if err != nil {
			return "", nil, err
		}
		pins = append(pins, os.NewFile(uintptr(handle), path))
		var info windows.ByHandleFileInformation
		if err := windows.GetFileInformationByHandle(handle, &info); err != nil ||
			info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 || info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY == 0 {
			return "", nil, api.ErrForbidden
		}
	}
	want, err := dir.Stat()
	if err != nil {
		return "", nil, err
	}
	got, err := pins[len(pins)-1].Stat()
	if err != nil || !os.SameFile(want, got) {
		return "", nil, api.ErrForbidden
	}
	return name, release, nil
}

// Set both the handle allowlist and job list at creation. A child can never
// run or spawn outside its kill-on-close job between launch and assignment.
func launch(job windows.Handle, dir *os.File, program string, argv, env []string, handles [3]windows.Handle) (windows.Handle, error) {
	attrs, err := windows.NewProcThreadAttributeList(2)
	if err != nil {
		return 0, err
	}
	defer attrs.Delete()
	const procThreadAttributeJobList = 0x0002000d
	if err := attrs.Update(procThreadAttributeJobList, unsafe.Pointer(&job), unsafe.Sizeof(job)); err != nil {
		return 0, err
	}
	if err := attrs.Update(windows.PROC_THREAD_ATTRIBUTE_HANDLE_LIST, unsafe.Pointer(&handles[0]), unsafe.Sizeof(handles)); err != nil {
		return 0, err
	}
	// The handle-list attribute is effective only for inheritable handles.
	for _, handle := range handles {
		if err := windows.SetHandleInformation(handle, windows.HANDLE_FLAG_INHERIT, windows.HANDLE_FLAG_INHERIT); err != nil {
			return 0, err
		}
		defer windows.SetHandleInformation(handle, windows.HANDLE_FLAG_INHERIT, 0)
	}
	cwd, release, err := pinDirectory(dir)
	if err != nil {
		return 0, err
	}
	defer release()
	dirPtr, err := windows.UTF16PtrFromString(cwd)
	if err != nil {
		return 0, err
	}
	exePtr, err := windows.UTF16PtrFromString(program)
	if err != nil {
		return 0, err
	}
	cmdline, err := windows.UTF16PtrFromString(windows.ComposeCommandLine(argv))
	if err != nil {
		return 0, err
	}
	var environment []uint16
	for _, item := range env {
		word, err := windows.UTF16FromString(item)
		if err != nil {
			return 0, err
		}
		environment = append(environment, word...)
	}
	environment = append(environment, 0)
	var info windows.StartupInfoEx
	info.Cb = uint32(unsafe.Sizeof(info))
	info.ProcThreadAttributeList = attrs.List()
	info.Flags = windows.STARTF_USESTDHANDLES
	info.StdInput, info.StdOutput, info.StdErr = handles[0], handles[1], handles[2]
	flags := uint32(windows.CREATE_UNICODE_ENVIRONMENT | windows.EXTENDED_STARTUPINFO_PRESENT | windows.CREATE_NO_WINDOW)
	var pi windows.ProcessInformation
	err = windows.CreateProcess(exePtr, cmdline, nil, nil, true, flags, &environment[0], dirPtr, &info.StartupInfo, &pi)
	runtime.KeepAlive(handles)
	runtime.KeepAlive(job)
	if err != nil {
		return 0, err
	}
	windows.CloseHandle(pi.Thread)
	return pi.Process, nil
}

func run(ctx context.Context, dir *os.File, program string, argv, env []string, stdout, stderr *capture) (int, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, err
	}
	defer windows.CloseHandle(job)
	var limits windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		return 0, err
	}
	in, err := os.Open(os.DevNull)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	outRead, outWrite, err := os.Pipe()
	if err != nil {
		return 0, err
	}
	defer outRead.Close()
	defer outWrite.Close()
	errRead, errWrite, err := os.Pipe()
	if err != nil {
		return 0, err
	}
	defer errRead.Close()
	defer errWrite.Close()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	proc, err := launch(job, dir, program, argv, env, [3]windows.Handle{
		windows.Handle(in.Fd()), windows.Handle(outWrite.Fd()), windows.Handle(errWrite.Fd()),
	})
	if err != nil {
		return 0, err
	}
	defer windows.CloseHandle(proc)
	outWrite.Close()
	errWrite.Close()
	var drains sync.WaitGroup
	drains.Add(2)
	go func() { defer drains.Done(); _, _ = io.Copy(stdout, outRead) }()
	go func() { defer drains.Done(); _, _ = io.Copy(stderr, errRead) }()
	exited := make(chan error, 1)
	go func() {
		_, err := windows.WaitForSingleObject(proc, windows.INFINITE)
		exited <- err
	}()
	select {
	case err = <-exited:
		_ = windows.TerminateJobObject(job, 1)
	case <-ctx.Done():
		_ = windows.TerminateJobObject(job, 1)
		err = <-exited
	}
	closePipes := time.AfterFunc(time.Second, func() {
		outRead.Close()
		errRead.Close()
	})
	drains.Wait()
	closePipes.Stop()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err != nil {
		return 0, err
	}
	var code uint32
	err = windows.GetExitCodeProcess(proc, &code)
	return int(code), err
}
