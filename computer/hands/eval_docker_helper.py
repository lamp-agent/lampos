"""Fixed eval getters and actions. Runs as the container user with no network."""
from contextlib import contextmanager
import ctypes
import hashlib
import http.client
import json
import os
import re
import secrets
import sqlite3
import stat
import subprocess
import sys
import time

LIMIT = 64 * 1024
DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
ROOT = "/home/lamp/workspace/eval-data"
MAX_DIRS = 64
MAX_DEPTH = 16


def dir_parents(path):
    parts = path.split("/")
    return {"/".join(parts[:n]) for n in range(1, len(parts))}


def check_layout(dirs, files):
    if len(dirs) > MAX_DIRS or len(files) > 32 or dirs.intersection(files):
        raise ValueError()
    for path in dirs:
        if path.count("/") >= MAX_DEPTH or len(path.encode("utf-8")) > 240:
            raise ValueError()
    for path in files:
        if len(path.encode("utf-8")) > 240:
            raise ValueError()


def inventory(root):
    dirs, files = set(), {}
    for folder, children, names, fd in os.fwalk(".", dir_fd=root, follow_symlinks=False):
        for name in children + names:
            path = os.path.normpath(os.path.join(folder, name))
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                dirs.add(path)
            elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                files[path] = info.st_size
            else:
                raise ValueError()
        check_layout(dirs, files)
    return dirs, files


@contextmanager
def parent_dir(root, path, create):
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError()
    fd = os.dup(root)
    try:
        for component in parts[:-1]:
            if create:
                try:
                    os.mkdir(component, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(component, DIR, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd, parts[-1]
    finally:
        os.close(fd)


def write_file(root, path, text):
    data = text.encode("utf-8")
    if len(data) > LIMIT:
        raise ValueError()
    dirs, files = inventory(root)
    files[path] = len(data)
    check_layout(dirs | dir_parents(path), files)
    if sum(files.values()) > 256 * 1024:
        raise ValueError()
    with parent_dir(root, path, True) as (fd, name):
        tmp = ".eval-" + secrets.token_hex(16)
        new = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=fd)
        try:
            with os.fdopen(new, "wb") as dest:
                dest.write(data)
            os.replace(tmp, name, src_dir_fd=fd, dst_dir_fd=fd)
        finally:
            try:
                os.unlink(tmp, dir_fd=fd)
            except FileNotFoundError:
                pass


def rename_directory(root, source, dest):
    dirs, files = inventory(root)
    parent = dest.rpartition("/")[0]
    if (source not in dirs or dest in dirs or dest in files or
            dest.startswith(source + "/") or (parent and parent not in dirs)):
        raise ValueError()

    def moved(path):
        if path == source or path.startswith(source + "/"):
            return dest + path[len(source):]
        return path

    check_layout({moved(d) for d in dirs}, {moved(f) for f in files})
    with parent_dir(root, source, False) as (src_fd, src_name):
        with parent_dir(root, dest, False) as (dst_fd, dst_name):
            opened = os.open(src_name, DIR, dir_fd=src_fd)
            try:
                # RENAME_NOREPLACE rejects even an empty existing directory.
                # Both parents are pinned under the serialized trial workspace.
                libc = ctypes.CDLL(None, use_errno=True)
                rc = libc.renameat2(src_fd, os.fsencode(src_name), dst_fd,
                                    os.fsencode(dst_name), 1)
                if rc:
                    code = ctypes.get_errno()
                    raise OSError(code, os.strerror(code))
            finally:
                os.close(opened)


def create_directory(root, path):
    with parent_dir(root, path, True) as (parent, name):
        try:
            os.mkdir(name, 0o700, dir_fd=parent)
        except FileExistsError:
            os.close(os.open(name, DIR, dir_fd=parent))


def directory_probe(root, path):
    fd = os.dup(root)
    try:
        for component in path.split("/"):
            if component in ("", ".", ".."):
                raise ValueError()
            child = os.open(component, os.O_PATH | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
            mode = os.fstat(fd).st_mode
            if stat.S_ISREG(mode):
                return False, ""
            if not stat.S_ISDIR(mode):
                raise ValueError()
        return True, ""
    except FileNotFoundError:
        return False, ""
    finally:
        os.close(fd)


def file_probe(root, probe):
    try:
        with parent_dir(root, probe["path"], False) as (parent, name):
            if stat.S_ISDIR(os.stat(name, dir_fd=parent, follow_symlinks=False).st_mode):
                return False, ""
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
            with os.fdopen(fd, "rb") as src:
                st = os.fstat(src.fileno())
                if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
                    raise ValueError()
                if probe["kind"] == "file_exists":
                    return True, ""
                data = src.read(LIMIT + 1)
                if len(data) > LIMIT:
                    raise ValueError()
    except FileNotFoundError:
        return False, ""
    if probe["kind"] == "file_sha256":
        return True, hashlib.sha256(data).hexdigest()
    return True, data.decode("utf-8")


def command_exit(root, path):
    """Execute one fixed file predicate on a descriptor pinned inside this trial."""
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError()
    fd = os.dup(root)
    try:
        remainder = ""
        for index, part in enumerate(parts):
            try:
                child = os.open(part, os.O_PATH | os.O_NOFOLLOW, dir_fd=fd)
            except FileNotFoundError:
                # The first missing component establishes a non-existent
                # suffix under this verified parent. Trial actions serialize.
                remainder = "/" + "/".join(parts[index:])
                break
            mode = os.fstat(child).st_mode
            os.close(fd)
            fd = child
            if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                raise ValueError()
            if index < len(parts) - 1 and not stat.S_ISDIR(mode):
                remainder = "/" + "/".join(parts[index + 1:])
                break
        target = "/proc/self/fd/" + str(fd) + remainder
        result = subprocess.run(["/usr/bin/test", "-f", target], pass_fds=(fd,),
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=3)
        if result.returncode not in (0, 1):
            raise RuntimeError("file predicate failed")
        return result.returncode
    finally:
        os.close(fd)


class Browser:
    def __init__(self, session, bind=False):
        import websocket
        for attempt in range(50):
            conn = http.client.HTTPConnection("127.0.0.1", 9222, timeout=1)
            try:
                conn.request("GET", "/json/list")
                body = conn.getresponse().read(65537)
                if len(body) > 65536:
                    raise ValueError()
                pages = [t["id"] for t in json.loads(body) if t["type"] == "page"
                         and re.fullmatch(r"[a-fA-F0-9]{32}", t["id"])]
                with sqlite3.connect("/tmp/lamp-xdg/session-tabs.sqlite", timeout=5) as db:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("CREATE TABLE IF NOT EXISTS tabs (session TEXT PRIMARY KEY, target TEXT UNIQUE NOT NULL)")
                    row = db.execute("SELECT target FROM tabs WHERE session = ?", (session,)).fetchone()
                    page = row[0] if row else next(iter(pages))
                    if page not in pages:
                        raise ValueError()
                    if bind and not row:
                        db.execute("INSERT INTO tabs VALUES (?, ?)", (session, page))
                self.ws = websocket.create_connection(
                    "ws://127.0.0.1:9222/devtools/page/" + page, timeout=5, suppress_origin=True)
                return
            except (OSError, StopIteration):
                if attempt == 49:
                    raise
                time.sleep(0.1)
            finally:
                conn.close()

    def call(self, method, **params):
        self.ws.send(json.dumps({"id": 1, "method": method, "params": params}))
        while True:
            reply = json.loads(self.ws.recv())
            if reply.get("id") == 1:
                return reply["result"]

    def element(self, selector):
        doc = self.call("DOM.getDocument")["root"]["nodeId"]
        node = self.call("DOM.querySelector", nodeId=doc, selector=selector)["nodeId"]
        if node:
            return self.call("DOM.resolveNode", nodeId=node)["object"]["objectId"]
        return None

    def apply(self, element, fn, args):
        value = self.call("Runtime.callFunctionOn", objectId=element, functionDeclaration=fn,
                          arguments=[{"value": arg} for arg in args], returnByValue=True)
        if "exceptionDetails" in value:
            raise ValueError()
        return value["result"]["value"]


def browser_op(q):
    b = Browser(q["session_id"], bind=q["op"] == "setup")
    try:
        if q["op"] == "setup":
            frame = b.call("Page.getFrameTree")["frameTree"]["frame"]["id"]
            b.call("Page.setDocumentContent", frameId=frame, html=q["page"])
            return True, ""
        spec = q.get("action") or q["probe"]
        element = b.element(spec["selector"])
        if q["op"] == "probe":
            if element is None:
                return False, ""
            if spec["kind"] == "dom_exists":
                return True, ""
            text = b.apply(element, "function(){return this.matches('input,textarea,select') ? this.value : this.textContent}", [])
            if len(text.encode("utf-8")) > LIMIT:
                raise ValueError()
            return True, text
        if element is None:
            raise ValueError()
        if spec["action"] == "type":
            ok = b.apply(element, """function(text) {
                if (!this.matches('textarea,input[type=text],input:not([type])')) return false;
                if (new TextEncoder().encode(this.value + text).length > 65536) return false;
                this.value += text;
                return true;
            }""", [spec.get("text", "")])
            if not ok:
                raise ValueError()
        else:
            b.apply(element, "function(){this.click();return true}", [])
        return True, ""
    finally:
        b.ws.close()


def launch_app(q):
    app = {"file_manager": "/usr/bin/thunar", "text_editor": "/usr/bin/mousepad"}[q["app"]]
    argv = [app]
    if q.get("open") or q["app"] == "file_manager":
        argv.append(os.path.join(ROOT, q.get("open", "")))
    # The per-trial desktop owns these processes until the container is removed.
    env = dict(os.environ, DISPLAY=":1", XDG_RUNTIME_DIR="/tmp/lamp-xdg",
               DBUS_SESSION_BUS_ADDRESS="unix:path=/tmp/lamp-xdg/bus")
    app = subprocess.Popen(argv, cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(20):
        if app.poll() is not None:
            break
        windows = subprocess.run(["/usr/bin/xdotool", "search", "--onlyvisible", "--pid", str(app.pid)],
                                 env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                 stderr=subprocess.DEVNULL, timeout=1)
        if windows.returncode == 0:
            return
        time.sleep(0.1)
    raise RuntimeError("evaluation app did not create a visible window")


def dispatch(root, q):
    if q["op"] == "setup":
        for path in q.get("directories", []):
            create_directory(root, path)
        for path, text in q.get("files", {}).items():
            write_file(root, path, text)
        if q.get("page"):
            return browser_op(q)
        if q.get("app"):
            launch_app(q)
        return True, ""
    if q["op"] == "probe" and q["probe"]["kind"].startswith("file_"):
        return file_probe(root, q["probe"])
    if q["op"] == "probe" and q["probe"]["kind"] == "directory_exists":
        return directory_probe(root, q["probe"]["path"])
    if q["op"] == "action" and q["action"]["action"] == "write_file":
        a = q["action"]
        write_file(root, a["path"], a.get("text", ""))
        return True, ""
    if q["op"] == "action" and q["action"]["action"] == "rename_directory":
        rename_directory(root, q["action"]["path"], q["action"]["destination"])
        return True, ""
    return browser_op(q)


def main(q):
    if q["op"] == "setup":
        os.mkdir(ROOT, 0o700)
    root = os.open(ROOT, DIR)
    try:
        if q["op"] == "probe" and q["probe"]["kind"] == "command_exit":
            code = command_exit(root, q["probe"]["path"])
            return {"exists": code == 0, "exit_code": code}
        exists, value = dispatch(root, q)
        return {"exists": exists, "value": value, "exit_code": 0 if exists else 1}
    finally:
        os.close(root)


try:
    json.dump(main(json.load(sys.stdin)), sys.stdout)
except (ValueError, IsADirectoryError, NotADirectoryError, FileExistsError, FileNotFoundError):
    sys.exit(2)
