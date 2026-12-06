"""Supervise a single non-TTY Docker exec as the guest user.

The first argv value frames the child's stdin. The remainder of this exec's
private input stream carries owner cancellation and is never given to the child.
"""
import os
import select
import signal
import subprocess
import sys
import tempfile
import time


def signal_group(child, sig):
    try:
        os.killpg(child.pid, sig)
    except ProcessLookupError:
        pass


def supervise(child, timeout):
    # Hold the unreaped group leader until the signal decision. Its PID
    # cannot be reused for another exec or a different session's group.
    pidfd = os.pidfd_open(child.pid)
    readers = [0, pidfd]
    deadline = time.monotonic() + timeout
    expired = False
    try:
        while True:
            ready, _, _ = select.select(readers, [], [], max(0, deadline - time.monotonic()))
            if 0 in ready:
                control = os.read(0, 1)
                if control == b"C":
                    signal_group(child, signal.SIGKILL)
                    child.wait()
                    os.write(2, b"\nLAMP-STOP:ACK\n")
                    return
                # A disconnected controller has not requested cancellation.
                # The guest still enforces the original operation deadline.
                if not control:
                    readers.remove(0)
            if pidfd in ready:
                if expired:
                    signal_group(child, signal.SIGKILL)
                code = child.wait()
                break
            if time.monotonic() >= deadline:
                if expired:
                    signal_group(child, signal.SIGKILL)
                    child.wait()
                    break
                signal_group(child, signal.SIGTERM)
                expired = True
                deadline = time.monotonic() + 1
        if expired:
            sys.exit(124)
        code = code if code >= 0 else 128 - code
        os.write(2, b"\nLAMP-EXIT:%03d\n" % code)
    finally:
        os.close(pidfd)


def main():
    size = int(sys.argv[1])
    timeout = float(sys.argv[2])
    with tempfile.TemporaryFile() as payload:
        while size:
            chunk = os.read(0, min(65536, size))
            if not chunk:
                sys.exit(125)
            payload.write(chunk)
            size -= len(chunk)
        payload.seek(0)
        try:
            child = subprocess.Popen(sys.argv[3:], stdin=payload, start_new_session=True)
        except (FileNotFoundError, PermissionError) as err:
            code = 127 if isinstance(err, FileNotFoundError) else 126
            os.write(2, b"\nLAMP-EXIT:%03d\n" % code)
            return
        try:
            supervise(child, timeout)
        except BaseException:
            if child.returncode is None:
                signal_group(child, signal.SIGKILL)
                child.wait()
            raise


main()
