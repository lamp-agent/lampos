"""Enter an authenticated session in standalone Docker images, as uid 1000."""
import datetime
import errno
import fcntl
import json
import os
import re
import secrets
import shutil
import stat
import sys

ROOT = "/home/lamp/workspace"
MAX_INDEX = 8 << 20


def directory(parent, name):
    try:
        os.mkdir(name, mode=0o700, dir_fd=parent)
    except FileExistsError:
        pass
    return os.open(name, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)


def valid_session(session):
    return (re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", session)
            and not re.fullmatch(r"(?:AUX|CON|NUL|PRN|COM[0-9]|LPT[0-9])", session, re.I))


def read_entries(sessions):
    try:
        fd = os.open("index.json", os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=sessions)
    except FileNotFoundError:
        return {}
    with os.fdopen(fd, "rb") as f:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_INDEX:
            raise ValueError("invalid workspace index")
        raw = f.read(MAX_INDEX + 1)
    if len(raw) > MAX_INDEX:
        raise ValueError("workspace index exceeds limit")
    rows = json.loads(raw)
    if not isinstance(rows, list):
        raise ValueError("invalid workspace index")
    return {r["session_id"]: r for r in rows}


def write_entries(sessions, entries, public=False):
    data = json.dumps([entries[k] for k in sorted(entries)], ensure_ascii=False).encode()
    if len(data) > MAX_INDEX:
        raise ValueError("workspace index exceeds limit")
    temp = ".index-" + secrets.token_hex(16)
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=sessions)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            if public:
                os.fchmod(f.fileno(), 0o644)
            os.fsync(f.fileno())
        os.replace(temp, "index.json", src_dir_fd=sessions, dst_dir_fd=sessions)
        os.fsync(sessions)
    finally:
        try:
            os.unlink(temp, dir_fd=sessions)
        except FileNotFoundError:
            pass


def enter(root, session, kind, title, agent, version):
    version = agent_version(agent, version)
    if not valid_session(session) or kind not in ("", "PRIMARY_DOT", "TASK_SUBSESSION") or len(title) > 255:
        raise ValueError("invalid session metadata")
    base = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for child in ("shared", "env"):
            os.close(directory(base, child))
        agents = directory(base, "agents")
        try:
            os.close(directory(agents, agent))
        finally:
            os.close(agents)
        sessions = directory(base, "sessions")
    finally:
        os.close(base)
    try:
        fcntl.flock(sessions, fcntl.LOCK_EX)
        entries = read_entries(sessions)
        cwd = directory(sessions, session)
        try:
            os.fchdir(cwd)
        finally:
            os.close(cwd)
        existing = session in entries
        row = entries.setdefault(session, {"session_id": session, "session_kind": "", "title": ""})
        record_agent(row, existing, agent, version)
        row["session_kind"] = kind or row["session_kind"]
        row["title"] = title or row["title"]
        row["updated_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
        write_entries(sessions, entries)
    finally:
        os.close(sessions)
    set_environment(root, session, agent, version)


def set_environment(root, session, agent, version):
    os.environ.update(
        LAMP_WORKSPACE_ROOT=root, LAMP_SHARED_DIR=root + "/shared", LAMP_ENV_DIR=root + "/env",
        LAMP_SESSION_ID=session, LAMP_SESSION_DIR=root + "/sessions/" + session,
        LAMP_AGENT_ID=agent, LAMP_AGENT_VERSION=str(version), LAMP_AGENT_DIR=root + "/agents/" + agent,
        PYTHONPATH=root + "/env/python",
    )


def marker_ready(sessions):
    try:
        fd = os.open(".lamp-sessions-v2", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=sessions)
    except OSError as error:
        if error.errno in (errno.ENOENT, errno.ELOOP, errno.ENXIO, errno.EACCES):
            return False
        raise
    try:
        info = os.fstat(fd)
        return info.st_uid == 0 and stat.S_ISREG(info.st_mode) and os.read(fd, 17) == b"lamp-sessions-v2"
    finally:
        os.close(fd)


def personal_parent(base):
    directory_fd = os.open("sessions", os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=base)
    info = os.fstat(directory_fd)
    if info.st_uid != 0 or stat.S_IMODE(info.st_mode) != 0o755 or not marker_ready(directory_fd):
        os.close(directory_fd)
        raise ValueError("personal workspace is not initialized")
    return directory_fd


def agent_version(agent, version):
    if (not isinstance(agent, str) or len(agent) > 64
            or not re.fullmatch(r"[a-z][a-z0-9]*(-[a-z0-9]+)*", agent)
            or re.fullmatch(r"aux|con|nul|prn|(com|lpt)[0-9]", agent)):
        raise ValueError("invalid agent id")
    if not re.fullmatch(r"[1-9][0-9]{0,18}", str(version)) or int(version) > (1 << 63) - 1:
        raise ValueError("invalid agent version")
    return int(version)


def initialize_agents(base):
    # The sticky root and root-owned parent keep the namespace entries stable.
    # Refuse any user-controlled object already occupying the reserved name.
    try:
        os.mkdir("agents", mode=0o755, dir_fd=base)
        created = True
    except FileExistsError:
        created = False
    parent = os.open("agents", os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=base)
    try:
        if created:
            os.fchmod(parent, 0o755)
        info = os.fstat(parent)
        if info.st_uid != 0 or stat.S_IMODE(info.st_mode) != 0o755:
            raise ValueError("invalid agent directory parent")
        os.fsync(base)
    finally:
        os.close(parent)


def personal_agent(base, action, agent):
    parent = os.open("agents", os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=base)
    try:
        info = os.fstat(parent)
        if info.st_uid != 0 or stat.S_IMODE(info.st_mode) != 0o755:
            raise ValueError("invalid agent directory parent")
        if action == "--create-personal":
            fcntl.flock(parent, fcntl.LOCK_EX)
        try:
            info = os.stat(agent, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            info = None
        if info is not None:
            if not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, 1000):
                raise ValueError("invalid agent directory")
            if info.st_uid == 1000:
                return
        if action == "--prepare-personal":
            sys.exit(81)
        if action != "--create-personal":
            raise ValueError("agent directory not prepared")
        # Only the fixed-purpose sidecar may assign a directory to UID 1000.
        fd = directory(parent, agent)
        try:
            os.fchmod(fd, 0o700)
            os.fchown(fd, 1000, 1000)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.fsync(parent)
    finally:
        os.close(parent)


def record_agent(row, existing, agent, version):
    if existing and (row.get("agent_id") != agent
                     or not isinstance(row.get("agent_version"), int)
                     or version < row["agent_version"]):
        raise ValueError("session agent identity conflict")
    row["agent_id"], row["agent_version"] = agent, version


def initialize_personal(root):
    base = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(base, fcntl.LOCK_EX)
        os.fchown(base, 0, 1000)
        os.fchmod(base, 0o1770)
        initialize_agents(base)
        for child in ("shared", "env", "browser-profile"):
            directory_fd = directory(base, child)
            try:
                os.fchown(directory_fd, 1000, 1000)
                os.fchmod(directory_fd, 0o700)
            finally:
                os.close(directory_fd)
        sessions = directory(base, "sessions")
        try:
            if os.fstat(sessions).st_uid != 0:
                raise ValueError("invalid sessions directory owner")
            os.fchmod(sessions, 0o755)
            if marker_ready(sessions):
                return
            # Only a fresh or interrupted initialization can publish the marker.
            # An unmarked populated workspace is left intact.
            names = os.listdir(sessions)
            if names:
                if names != ["index.json"] or read_entries(sessions):
                    raise ValueError("sessions exist without a workspace marker")
            else:
                write_entries(sessions, {}, public=True)
            marker = os.open(".lamp-sessions-v2", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644, dir_fd=sessions)
            with os.fdopen(marker, "wb") as f:
                f.write(b"lamp-sessions-v2")
                f.flush()
                os.fchmod(f.fileno(), 0o644)
                os.fsync(f.fileno())
            os.fsync(sessions)
            os.fsync(base)
        finally:
            os.close(sessions)
    finally:
        os.close(base)


def personal(root, args):
    action, session = args[:2]
    if not valid_session(session):
        raise ValueError("invalid session")
    if action == "--enter-personal":
        if os.geteuid() != 1000:
            raise PermissionError("session workloads require uid 1000")
    elif os.geteuid() != 0:
        raise PermissionError("workspace administration requires uid 0")
    base = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if action != "--purge-personal":
            agent, value = args[2:4]
            version = agent_version(agent, value)
            personal_agent(base, action, agent)
        sessions = personal_parent(base)
    finally:
        os.close(base)
    lock = None
    try:
        if action != "--enter-personal":
            lock = os.open(".admin.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600, dir_fd=sessions)
            fcntl.flock(lock, fcntl.LOCK_EX)
        marker = ".purged-" + session
        if action == "--purge-personal":
            try:
                fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=sessions)
            except FileExistsError:
                pass
            else:
                os.close(fd)
            os.fsync(sessions)
            # When another process opens a file, its file descriptor names the
            # original inode. The persistent tombstone bars future admission.
            if not shutil.rmtree.avoids_symlink_attacks:
                raise RuntimeError("descriptor-relative removal required")
            try:
                shutil.rmtree(session, dir_fd=sessions)
            except FileNotFoundError:
                pass
            rows = read_entries(sessions)
            rows.pop(session, None)
            write_entries(sessions, rows, public=True)
            return
        try:
            os.stat(marker, dir_fd=sessions, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise ValueError("session was purged")
        if action == "--enter-personal":
            cwd = os.open(session, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=sessions)
            try:
                if os.fstat(cwd).st_uid != 1000:
                    raise ValueError("invalid session ownership")
                os.fchdir(cwd)
            finally:
                os.close(cwd)
        else:
            kind, title = args[4:]
            if kind not in ("", "PRIMARY_DOT", "TASK_SUBSESSION") or len(title) > 255:
                raise ValueError("invalid session metadata")
            rows = read_entries(sessions)
            existing = session in rows
            row = rows.setdefault(session, {"session_id": session, "session_kind": "", "title": ""})
            record_agent(row, existing, agent, version)
            if row["session_kind"] and kind and row["session_kind"] != kind:
                raise ValueError("session kind conflict")
            try:
                info = os.stat(session, dir_fd=sessions, follow_symlinks=False)
            except FileNotFoundError:
                info = None
            if info is None or info.st_uid != 1000:
                if action == "--prepare-personal":
                    sys.exit(81)  # The restricted sidecar creates the uid-1000 directory.
                cwd = directory(sessions, session)
                try:
                    os.fchmod(cwd, 0o700)
                    os.fchown(cwd, 1000, 1000)
                finally:
                    os.close(cwd)
            elif not stat.S_ISDIR(info.st_mode):
                raise ValueError("invalid session working directory")
            row["session_kind"] = kind or row["session_kind"]
            row["title"] = title or row["title"]
            row["updated_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
            write_entries(sessions, rows, public=True)
            return
    finally:
        if lock is not None:
            os.close(lock)
        os.close(sessions)
    set_environment(root, session, agent, version)
    os.execvp(args[4], args[4:])


if __name__ == "__main__":
    if sys.argv[1:] == ["--initialize-personal"] and os.geteuid() == 0:
        initialize_personal(ROOT)
        sys.exit(0)
    if sys.argv[1] in ("--prepare-personal", "--create-personal", "--purge-personal", "--enter-personal"):
        personal(ROOT, sys.argv[1:])
        sys.exit(0)
    if sys.argv[1] == "--scope-worker":
        session, agent, version, kind, title, command, *args = sys.argv[2:]
        enter(ROOT, session, kind, title, agent, version)
        os.execvp(command, [command, *args])
    sys.exit("unknown workspace operation")
