"""Bounded CDP bridge inside one owner's desktop network namespace."""
import base64
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
import http.client
import io
import json
import math
import os
import re
import sqlite3
import sys
import time

try:
    import fcntl
except ImportError:
    fcntl = None

from PIL import Image, ImageDraw
import websocket


STATE_DB = "/tmp/lamp-xdg/session-tabs.sqlite"
MAX_ELEMENTS = 96
MAX_STRUCTURE = 40
MAX_FRAMES = 24
MAX_MESSAGE = 8 << 20
INTERACTIVE = frozenset((
    "button", "link", "textbox", "searchbox", "combobox", "checkbox", "radio",
    "switch", "slider", "spinbutton", "menuitem", "menuitemcheckbox", "menuitemradio",
    "tab", "option", "treeitem", "listbox", "gridcell", "scrollbar", "Canvas",
))
STRUCTURE = frozenset(("RootWebArea", "heading", "main", "navigation", "StaticText", "alert"))
KEY_CODES = {
    "Enter": 13, "Tab": 9, "Escape": 27, "Space": 32, "Home": 36,
    "ArrowLeft": 37, "ArrowUp": 38, "ArrowRight": 39, "ArrowDown": 40,
}


def chrome(method, path, expect_json=True):
    conn = http.client.HTTPConnection("127.0.0.1", 9222, timeout=2)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        body = response.read(1024 * 1024 + 1)
        if response.status != 200 or len(body) > 1024 * 1024:
            raise OSError("browser discovery failed")
        if expect_json:
            return json.loads(body)
    finally:
        conn.close()


def page_id(page):
    target = page.get("id", "")
    if (page.get("type") == "page" and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", target)
            and page.get("webSocketDebuggerUrl") == "ws://127.0.0.1:9222/devtools/page/" + target):
        return target


def resolve(session, close=False):
    # Each docker exec is a fresh process. Keep only this boot's tab bindings
    # in tmpfs and serialize first allocation for concurrent calls.
    db = sqlite3.connect(STATE_DB, timeout=5)
    try:
        with db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS tabs (session TEXT PRIMARY KEY, target TEXT UNIQUE NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS browser_refs (target TEXT PRIMARY KEY, refs TEXT NOT NULL)")
            pages = {target for page in chrome("GET", "/json/list") if (target := page_id(page))}
            allocated = set()
            for owner, target in db.execute("SELECT session, target FROM tabs").fetchall():
                if target not in pages:
                    db.execute("DELETE FROM tabs WHERE session = ?", (owner,))
                    db.execute("DELETE FROM browser_refs WHERE target = ?", (target,))
                else:
                    allocated.add(target)
                    if session == owner:
                        if close:
                            chrome("GET", "/json/close/" + target, expect_json=False)
                            db.execute("DELETE FROM tabs WHERE session = ?", (owner,))
                            db.execute("DELETE FROM browser_refs WHERE target = ?", (target,))
                            return
                        return target
            if close:
                return
            if len(allocated) >= 128:
                raise ValueError("too many open session tabs")
            target = page_id(chrome("PUT", "/json/new?about:blank"))
            if target is None or target in pages:
                raise ValueError("unexpected new target")
            db.execute("INSERT INTO tabs VALUES (?, ?)", (session, target))
            return target
    finally:
        db.close()


class CDPError(ValueError):
    pass


@dataclass
class Frame:
    target: str
    frame_id: str
    loader: str
    path: tuple
    root: int
    clip: tuple
    # Local target viewport to top-level viewport.
    transform: tuple
    roots: list = field(default_factory=list)
    elements: dict = field(default_factory=dict)


@dataclass
class Element:
    frame: Frame
    backend: int
    shadow_path: tuple
    tag: str
    attributes: dict
    parent: int
    child_frame: str = ""

    def identity(self):
        return [self.frame.target, self.frame.frame_id, self.frame.loader, self.backend]


def viewport(metrics):
    layout = metrics["cssLayoutViewport"]
    return layout["clientWidth"], layout["clientHeight"]


def quad_bounds(points):
    xs, ys = points[::2], points[1::2]
    return min(xs), min(ys), max(xs), max(ys)


def intersect(a, b):
    return max(a[0], b[0]), max(a[1], b[1]), min(a[2], b[2]), min(a[3], b[3])


def project(quad, transform):
    x, y, a, b, c, d = transform
    return [
        v
        for u, w in zip(quad[::2], quad[1::2])
        for v in (x + a*u + c*w, y + b*u + d*w)
    ]


def frame_transform(quad, width, height):
    x, y, right_x, right_y, _, _, bottom_x, bottom_y = quad
    return (x, y, (right_x-x)/width, (right_y-y)/width,
            (bottom_x-x)/height, (bottom_y-y)/height)


def caption(value):
    return " ".join(value.split())[:160] if isinstance(value, str) else ""


def attributes(node):
    values = node.get("attributes", ())
    allowed = {"type", "tabindex", "onclick", "contenteditable", "aria-label", "title"}
    return {k: v for k, v in zip(values[::2], values[1::2]) if k in allowed}


class Browser:
    def __init__(self, connection, target):
        self.connection = connection
        self.target = target
        self.counter = 0
        self.sessions = {}
        self.targets = {}
        self.frames = {}
        self.worlds = {}
        self.truncated = False
        self.size = None
        self.deadline = time.monotonic() + 10

    def call(self, method, params=None, target=None):
        self.counter += 1
        command = {"id": self.counter, "method": method, "params": params or {}}
        if time.monotonic() > self.deadline:
            raise CDPError("browser command timed out")
        if target is not None and target != self.target:
            command["sessionId"] = self.sessions.get(target)
            if not command["sessionId"]:
                raise CDPError("browser frame detached")
        self.connection.send(json.dumps(command))
        for _ in range(512):
            if time.monotonic() > self.deadline:
                raise CDPError("browser command timed out")
            raw = self.connection.recv()
            if len(raw) > MAX_MESSAGE:
                raise CDPError("browser response too large")
            reply = json.loads(raw)
            if reply.get("id") == command["id"]:
                if "error" in reply:
                    raise CDPError("browser command failed")
                return reply["result"]
            if reply.get("method") == "Target.attachedToTarget":
                params = reply["params"]
                info = params["targetInfo"]
                if info["type"] == "iframe" and len(self.sessions) < MAX_FRAMES:
                    self.sessions[info["targetId"]] = params["sessionId"]
            if reply.get("method") == "Target.detachedFromTarget":
                detached = reply["params"]["sessionId"]
                self.sessions = {key: value for key, value in self.sessions.items() if value != detached}
        raise CDPError("browser command event limit exceeded")

    def dimensions(self):
        if self.size is None:
            self.size = viewport(self.call("Page.getLayoutMetrics"))
        return self.size

    def discover(self):
        if self.frames:
            return
        # Flattened child sessions expose cross-origin out-of-process frames
        # without disabling site isolation or granting universal script access.
        attach = {"autoAttach": True, "waitForDebuggerOnStart": False, "flatten": True,
                  "filter": [{"type": "iframe"}, {"exclude": True}]}
        width, height = self.dimensions()
        pending = [(self.target, (), (0, 0, width, height), (0, 0, 1, 0, 0, 1))]
        while pending and len(self.targets) < MAX_FRAMES:
            target, path, clip, transform = pending.pop(0)
            try:
                self.call("Target.setAutoAttach", attach, target)
                frame_tree = self.call("Page.getFrameTree", target=target)["frameTree"]
                root = self.call("DOM.getDocument", {"depth": -1, "pierce": True}, target)["root"]
            except CDPError:
                if target == self.target:
                    raise
                self.truncated = True
                continue
            loaders = {}
            trees = [frame_tree]
            while trees:
                info = trees.pop()
                loaders[info["frame"]["id"]] = info["frame"].get("loaderId", "")
                trees.extend(info.get("childFrames", ()))
            frame_id = frame_tree["frame"]["id"]
            self.targets[target] = frame_id
            frame = Frame(target, frame_id, loaders[frame_id], path, root["nodeId"], clip, transform)
            self.walk_document(frame, root, loaders, pending)
        if pending:
            self.truncated = True

    def walk_document(self, frame, document, loaders, pending):
        if len(self.frames) >= MAX_FRAMES:
            self.truncated = True
            return
        self.frames[frame.frame_id] = frame
        frame.roots.append(frame.root)
        # Exit ordinary DOM children and enter explicit shadow and frame
        # boundaries separately, including closed roots returned by CDP.
        stack = [(document, "", (), 0)]
        frame_count = 0
        while stack:
            node, selector, shadow_path, parent = stack.pop()
            tag = node.get("localName", "")
            backend = node.get("backendNodeId")
            if node.get("nodeType") == 1 and backend:
                frame.elements[backend] = Element(frame, backend, shadow_path, tag, attributes(node), parent,
                                                  node.get("frameId", ""))
                parent = backend
            counts = {}
            children = []
            for child in node.get("children", ()):
                if child.get("nodeType") != 1:
                    continue
                name = child.get("localName", "")
                counts[name] = counts.get(name, 0) + 1
                # CSS path is derived from tag names and positions only.
                part = (name if re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_-]*", name) else "*")
                part += f":nth-of-type({counts[name]})"
                path = " > ".join(filter(None, (selector, part)))
                children.append((child, path if len(path) <= 512 else part, shadow_path, parent))
            for shadow in node.get("shadowRoots", ()):
                if shadow.get("shadowRootType") in ("open", "closed"):
                    frame.roots.append(shadow["nodeId"])
                    children.append((shadow, "", (*shadow_path[-7:], selector), parent))
            stack.extend(reversed(children))
            child_frame = node.get("frameId")
            if tag not in ("frame", "iframe") or not child_frame:
                continue
            frame_count += 1
            if len(self.frames) + len(pending) >= MAX_FRAMES:
                self.truncated = True
                continue
            path = (*frame.path, f"frame[{frame_count}]")
            content = node.get("contentDocument")
            # An offscreen frame remains searchable by selector.
            try:
                box = self.call("DOM.getBoxModel", {"backendNodeId": backend}, frame.target)["model"]
                quad = project(box["content"], frame.transform)
                clip = intersect(frame.clip, quad_bounds(quad))
            except CDPError:
                quad = None
                clip = (0, 0, 0, 0)
            if content and child_frame in loaders:
                child = Frame(frame.target, child_frame, loaders[child_frame], path,
                              content["nodeId"], clip, frame.transform)
                self.walk_document(child, content, loaders, pending)
            elif child_frame in self.sessions and quad and child_frame not in self.targets:
                try:
                    width, height = viewport(self.call("Page.getLayoutMetrics", target=child_frame))
                except CDPError:
                    self.truncated = True
                    continue
                if width > 0 and height > 0:
                    pending.append((child_frame, path, clip, frame_transform(quad, width, height)))
            else:
                self.truncated = True

    def ax(self, frame):
        return self.call("Accessibility.getFullAXTree", {"frameId": frame.frame_id}, frame.target)["nodes"]

    def element_value(self, element, function, *args):
        frame = element.frame
        world = self.worlds.get(frame.frame_id)
        if world is None:
            world = self.call("Page.createIsolatedWorld", {"frameId": frame.frame_id,
                              "worldName": "lamp.browser.action"}, frame.target)["executionContextId"]
            self.worlds[frame.frame_id] = world
        obj = self.call("DOM.resolveNode", {"backendNodeId": element.backend, "executionContextId": world,
                        "objectGroup": "lamp.browser.action"}, frame.target)["object"]["objectId"]
        result = self.call("Runtime.callFunctionOn", {"objectId": obj, "functionDeclaration": function,
                           "arguments": [{"value": arg} for arg in args], "returnByValue": True}, frame.target)
        if "exceptionDetails" in result:
            raise CDPError("browser target unavailable")
        return result["result"].get("value")

    def bbox(self, element, unclipped=False):
        try:
            result = self.call("DOM.getContentQuads", {"backendNodeId": element.backend}, element.frame.target)
        except CDPError:
            return None
        best, area = None, 0
        for quad in result["quads"]:
            if len(quad) != 8 or any(not math.isfinite(value) for value in quad):
                continue
            bounds = quad_bounds(project(quad, element.frame.transform))
            if not unclipped:
                bounds = intersect(bounds, element.frame.clip)
            x, y, right, bottom = bounds
            width, height = right-x, bottom-y
            if width >= 1 and height >= 1 and width*height > area:
                area = width*height
                best = {"x": round(x, 2), "y": round(y, 2),
                        "width": round(width, 2), "height": round(height, 2)}
        return best

    def resolve_ref(self, refs, ref):
        if not re.fullmatch(r"@e[1-9][0-9]{0,3}", ref):
            raise ValueError("invalid browser ref")
        identity = refs.get(ref)
        if identity is None:
            raise ValueError("browser ref missing from snapshot")
        return self.find_identity(identity)

    def find_identity(self, identity):
        self.discover()
        target, frame_id, loader, backend = identity
        frame = self.frames.get(frame_id)
        element = frame.elements.get(backend) if frame and frame.loader else None
        if element is None or element.identity() != [target, frame_id, loader, backend]:
            raise ValueError("browser ref is stale")
        return element

    def selector(self, selector):
        self.discover()
        if selector.startswith("aria="):
            name = selector.removeprefix("aria=")
            matches = [
                frame.elements[node["backendDOMNodeId"]]
                for frame in self.frames.values() for node in self.ax(frame)
                if not node.get("ignored") and caption(node.get("name", {}).get("value")) == name
                and node.get("backendDOMNodeId") in frame.elements
            ]
            unique = {(match.frame.target, match.backend): match for match in matches}
            if len(unique) != 1:
                raise ValueError("accessible name missing or ambiguous")
            return next(iter(unique.values()))
        for frame in self.frames.values():
            for root in frame.roots:
                result = self.call("DOM.querySelector", {"nodeId": root, "selector": selector}, frame.target)
                if result["nodeId"]:
                    node = self.call("DOM.describeNode", {"nodeId": result["nodeId"]}, frame.target)["node"]
                    element = frame.elements.get(node["backendNodeId"])
                    if element is not None:
                        return element
        raise ValueError("element not found")

    def snapshot(self):
        self.discover()
        nodes, elements, refs = [], {}, {}
        structure = 0
        for frame in self.frames.values():
            rows = {}
            marked = set()
            try:
                tree = self.ax(frame)
            except CDPError:
                if frame.target == self.target and not frame.path:
                    raise
                self.truncated = True
                continue
            for ax in tree:
                if ax.get("ignored"):
                    continue
                role = caption(ax.get("role", {}).get("value"))
                name = caption(ax.get("name", {}).get("value"))
                element = frame.elements.get(ax.get("backendDOMNodeId"))
                if element and interactive(element, role) and element.backend not in marked:
                    marked.add(element.backend)
                    self.add_mark(element, role, name, elements, refs, nodes, ax, rows)
                elif role in STRUCTURE and name:
                    if structure < MAX_STRUCTURE:
                        structure += 1
                        self.add_node(role, name, nodes, ax, rows)
                    else:
                        self.truncated = True
            # Canvas, click handlers and editable widgets can have no AX node.
            for element in frame.elements.values():
                if element.backend not in marked and interactive(element, ""):
                    self.add_mark(element, element.tag, "", elements, refs, nodes, {}, {})
        width, height = self.dimensions()
        return {"nodes": nodes, "elements": elements, "viewport": {"width": width, "height": height},
                "truncated": self.truncated}, refs

    def add_mark(self, element, role, name, elements, refs, nodes, ax, rows):
        if len(elements) >= MAX_ELEMENTS:
            self.truncated = True
            return
        if element.attributes.get("type", "").lower() in ("hidden", "password"):
            return
        bbox = self.bbox(element, unclipped=True)
        visible_box = self.visible_bbox(element, bbox) if bbox else None
        ref = f"@e{len(elements)+1}"
        role = role if role and role != "generic" else element.tag
        name = name or caption(element.attributes.get("aria-label", element.attributes.get("title", "")))
        elements[ref] = {"role": role, "name": name,
                         "bbox": visible_box or bbox or {"x": 0, "y": 0, "width": 0, "height": 0},
                         "frame_path": element.frame.path,
                         "shadow_path": element.shadow_path, "visible": visible_box is not None}
        refs[ref] = element.identity()
        self.add_node(role, name, nodes, ax, rows, ref)

    def add_node(self, role, name, nodes, ax, rows, ref=None):
        row = {"role": {"value": role}}
        if name:
            row["name"] = {"value": name}
        if ref:
            row["ref"] = ref
        parent = rows.get(ax.get("parentId"))
        if parent is not None:
            row["parent"] = parent
        if "nodeId" in ax:
            rows[ax["nodeId"]] = len(nodes)
        nodes.append(row)

    def visible_bbox(self, element, box=None):
        box = box or self.bbox(element)
        if box is None:
            return None
        x, y = box["x"], box["y"]
        x, y, right, bottom = intersect((x, y, x + box["width"], y + box["height"]), element.frame.clip)
        if right - x < 1 or bottom - y < 1:
            return None
        try:
            visible = self.element_value(element, VISIBLE)
        except CDPError:
            return None
        if visible:
            return {"x": x, "y": y, "width": right - x, "height": bottom - y}

    def element_at(self, x, y):
        self.discover()
        target = self.target
        local_x, local_y = x, y
        for _ in range(MAX_FRAMES):
            hit = self.call("DOM.getNodeForLocation", {"x": int(local_x), "y": int(local_y)}, target)
            frame = self.frames.get(hit["frameId"])
            element = frame.elements.get(hit["backendNodeId"]) if frame else None
            child = self.frames.get(element.child_frame) if element else frame
            if child is None or child.target == target:
                if element is None:
                    raise ValueError("browser target unavailable")
                return element
            origin_x, origin_y, a, b, c, d = child.transform
            determinant = a*d - b*c
            if not determinant:
                break
            local_x = (d*(x-origin_x) - c*(y-origin_y))/determinant
            local_y = (a*(y-origin_y) - b*(x-origin_x))/determinant
            target = child.target
        raise ValueError("browser target unavailable")

    def position(self, element):
        box = self.visible_bbox(element)
        if box is None:
            self.call("DOM.scrollIntoViewIfNeeded", {"backendNodeId": element.backend}, element.frame.target)
            identity = element.identity()
            self.frames.clear()
            self.targets.clear()
            element = self.find_identity(identity)
            box = self.visible_bbox(element)
        if box is None:
            raise ValueError("browser target is not visible")
        return box["x"] + box["width"]/2, box["y"] + box["height"]/2

    def mouse(self, event, x, y, **params):
        self.call("Input.dispatchMouseEvent", {"type": event, "x": x, "y": y, **params})

    def click(self, x, y, element=None):
        self.mouse("mouseMoved", x, y)
        if element:
            hit = self.element_at(x, y)
            while hit and hit.frame.frame_id == element.frame.frame_id and hit.backend != element.backend:
                hit = hit.frame.elements.get(hit.parent)
            if hit is None or hit.identity() != element.identity():
                raise ValueError("browser target is obscured")
        self.mouse("mousePressed", x, y, button="left", buttons=1, clickCount=1)
        self.mouse("mouseReleased", x, y, button="left", buttons=0, clickCount=1)

    def key(self, key, modifiers=0):
        params = {"key": " " if key == "Space" else key, "code": key,
                  "windowsVirtualKeyCode": KEY_CODES.get(key, ord("A")), "modifiers": modifiers}
        if key == "a":
            params["code"] = "KeyA"
        if key in ("Enter", "Space"):
            params["text"] = "\r" if key == "Enter" else " "
        self.call("Input.dispatchKeyEvent", {"type": "keyDown", **params})
        params.pop("text", None)
        self.call("Input.dispatchKeyEvent", {"type": "keyUp", **params})

    def focus(self, element):
        self.call("DOM.focus", {"backendNodeId": element.backend}, element.frame.target)
        if not self.element_value(element, FOCUSED):
            raise ValueError("browser target could not be focused")

    def select(self, element, value):
        if not isinstance(value, str) or not value or len(value.encode()) > 64 << 10:
            raise ValueError("invalid select option")
        index = self.element_value(element, SELECT_INDEX, value)
        if index is None or not 0 <= index <= 128:
            raise ValueError("browser select option unavailable")
        self.focus(element)
        self.key("Space")
        self.key("Home")
        for _ in range(index):
            self.key("ArrowDown")
        self.key("Enter")
        if not self.element_value(element, SELECTED, value):
            raise ValueError("browser select option could not be confirmed")

    def action(self, request, refs):
        action = request["action"]
        ref, selector = request.get("ref", ""), request.get("selector", "")
        point = request.get("x") is not None or request.get("y") is not None
        if sum(map(bool, (ref, selector, point))) > 1:
            raise ValueError("browser locator must be unique")
        if action == "scroll":
            dx, dy = request.get("delta_x", 0), request.get("delta_y", 0)
            if not all(number(delta) and abs(delta) <= 10000 for delta in (dx, dy)) or (dx, dy) == (0, 0):
                raise ValueError("browser scroll delta out of range")
        element = None
        if ref:
            element = self.resolve_ref(refs, ref)
        elif selector:
            if len(selector) > 4096:
                raise ValueError("browser selector too large")
            element = self.selector(selector)
        elif point:
            width, height = self.dimensions()
            x, y = request.get("x"), request.get("y")
            if not number(x) or not number(y) or not (0 <= x < width and 0 <= y < height):
                raise ValueError("browser coordinates outside viewport")
            if action == "select":
                element = self.element_at(x, y)
        elif action != "press":
            raise ValueError("browser target is required")
        value = request.get("text", "")
        if action in ("click", "hover", "scroll", "download"):
            if action == "download" and (element is None or not self.element_value(element, DOWNLOAD)):
                raise ValueError("browser download control unavailable")
            if element:
                x, y = self.position(element)
            if action == "hover":
                self.mouse("mouseMoved", x, y)
            elif action == "scroll":
                self.mouse("mouseWheel", x, y, deltaX=dx, deltaY=dy)
            else:
                self.click(x, y, element)
                if action == "click":
                    return {"clicked": True}
        elif action in ("type", "fill", "press"):
            if action == "press" and value not in KEY_CODES:
                raise ValueError("unsupported browser key")
            if action != "press" and (not isinstance(value, str) or "\0" in value or len(value.encode()) > 64 << 10):
                raise ValueError("browser text too large")
            if element:
                self.focus(element)
            elif point:
                self.click(x, y)
            if action == "press":
                self.key(value)
                return {"pressed": True}
            if action == "fill":
                self.key("a", modifiers=2)
            self.call("Input.insertText", {"text": value})
        elif action == "select" and element:
            self.select(element, value)
        elif action == "extract" and element:
            value = self.element_value(element, EXTRACT)
            if not isinstance(value, str):
                raise ValueError("browser extract target unavailable")
            return {"text": value}
        else:
            raise ValueError("browser target is required")
        return {"ok": True}


def interactive(element, role):
    return (role in INTERACTIVE or element.tag in ("button", "select", "textarea", "input", "canvas", "summary")
            or "onclick" in element.attributes or "tabindex" in element.attributes
            or element.attributes.get("contenteditable") in ("", "true", "plaintext-only"))


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


VISIBLE = """function () {
    return this.isConnected && this.checkVisibility({visibilityProperty: true, opacityProperty: true,
                                                     contentVisibilityAuto: true});
}"""
FOCUSED = "function () { return this.isConnected && this.getRootNode().activeElement === this; }"
SELECT_INDEX = """function (value) {
    if (!this.isConnected || this.localName !== 'select' || this.matches(':disabled') || this.multiple)
        return null;
    return Array.from(this.options).filter(o => !o.matches(':disabled')).findIndex(o => o.value === value);
}"""
SELECTED = "function (value) { return this.isConnected && this.value === value; }"
DOWNLOAD = """function () {
    return this.isConnected && (this.matches('button,[role=button]')
        || this.matches('a[href][download]') && /^https?:$/.test(this.protocol));
}"""
EXTRACT = """function () {
    if (!this.isConnected || this.matches('input,textarea,select')
        || this.querySelector('input[type=password],input[type=hidden]')) return null;
    return (this.innerText || '').slice(0, 16384);
}"""


def annotate(data, boxes, viewport_size):
    with Image.open(io.BytesIO(base64.b64decode(data, validate=True))) as source:
        if source.width*source.height > 16_000_000:
            raise ValueError("browser screenshot too large")
        image = source.convert("RGB")
    draw = ImageDraw.Draw(image)
    sx, sy = image.width/viewport_size[0], image.height/viewport_size[1]
    labels = []
    for ref, box in boxes.items():
        x, y = box["x"], box["y"]
        left, top = max(0, round(x*sx)), max(0, round(y*sy))
        right = min(image.width-1, round((x+box["width"])*sx))
        bottom = min(image.height-1, round((y+box["height"])*sy))
        if right <= left or bottom <= top:
            continue
        draw.rectangle((left, top, right, bottom), outline="black", width=3)
        if right-left > 2 and bottom-top > 2:
            draw.rectangle((left+1, top+1, right-1, bottom-1), outline="#ffe500")
        label = "[" + ref[1:] + "]"
        _, _, text_width, text_height = draw.textbbox((0, 0), label)
        width, height = text_width+5, text_height+5
        positions = ((left, top), (right-width, top), (left, bottom-height), (right-width, bottom-height))
        candidates = [
            (max(0, min(x, image.width-width-1)), max(0, min(y, image.height-height-1)))
            for x, y in positions
        ]
        for left, top in candidates:
            badge = (left, top, left+width, top+height)
            if not any(overlaps(badge, other) for other, _ in labels):
                break
        labels.append((badge, label))
    for badge, label in labels:
        left, top, _, _ = badge
        draw.rectangle(badge, fill="#ffe500", outline="black")
        draw.text((left+3, top+1), label, fill="black")
    out = io.BytesIO()
    image.save(out, format="PNG")
    return base64.b64encode(out.getvalue()).decode("ascii")


def overlaps(a, b):
    left, top, right, bottom = intersect(a, b)
    return right >= left and bottom >= top


def stored_refs(target):
    with closing(sqlite3.connect(STATE_DB, timeout=5)) as db:
        row = db.execute("SELECT refs FROM browser_refs WHERE target = ?", (target,)).fetchone()
    return json.loads(row[0]) if row else {}


def store_refs(target, refs):
    with closing(sqlite3.connect(STATE_DB, timeout=5)) as db, db:
        if refs:
            db.execute("INSERT OR REPLACE INTO browser_refs VALUES (?, ?)", (target, json.dumps(refs)))
        else:
            db.execute("DELETE FROM browser_refs WHERE target = ?", (target,))


def execute(browser, request):
    action = request["action"]
    if action in (
        "snapshot", "screenshot", "click", "type", "fill", "select",
        "press", "scroll", "hover", "download", "extract",
    ):
        browser.call("Page.bringToFront")
    if action == "navigate":
        store_refs(browser.target, {})
        return browser.call("Page.navigate", {"url": request["url"]})
    if action == "snapshot":
        result, refs = browser.snapshot()
        store_refs(browser.target, refs)
        return result
    if action == "screenshot":
        annotated = request.get("annotate_som", False)
        boxes = {}
        if annotated:
            refs = stored_refs(browser.target)
            if not refs:
                _, refs = browser.snapshot()
                store_refs(browser.target, refs)
            for ref in refs:
                try:
                    element = browser.resolve_ref(refs, ref)
                except ValueError:
                    continue
                box = browser.visible_bbox(element)
                if box:
                    boxes[ref] = box
        image = browser.call("Page.captureScreenshot", {"format": "png", "captureBeyondViewport": False})
        data = annotate(image["data"], boxes, browser.dimensions()) if boxes else image["data"]
        return {"mime_type": "image/png", "data": data}
    if action in ("click", "type", "fill", "select", "press", "scroll", "hover", "download", "extract"):
        return browser.action(request, stored_refs(browser.target) if request.get("ref") else {})
    if action == "cdp" and request["method"] in (
        "Accessibility.getFullAXTree", "DOM.getDocument", "Page.getLayoutMetrics", "Page.getNavigationHistory",
    ):
        return browser.call(request["method"], request.get("params", {}))
    raise ValueError("unsupported browser operation")


@contextmanager
def browser_lock():
    lock_dir = os.path.dirname(STATE_DB)
    if fcntl is None or not os.path.isdir(lock_dir):
        yield
        return
    with open(os.path.join(lock_dir, "browser-cdp.lock"), "a+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def main():
    request = json.load(sys.stdin)
    session = request.get("session_id")
    if (not isinstance(session, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", session)
            or re.fullmatch(r"(?:AUX|CON|NUL|PRN|COM[0-9]|LPT[0-9])", session, re.IGNORECASE)):
        raise ValueError("invalid session")
    with browser_lock():
        if sys.argv[1:] == ["--close-session"]:
            resolve(session, close=True)
            return
        for attempt in range(40):
            try:
                target = resolve(session)
                connection = websocket.create_connection("ws://127.0.0.1:9222/devtools/page/" + target,
                                                         timeout=5, suppress_origin=True)
                break
            except OSError:
                if attempt == 39:
                    raise
                time.sleep(0.1)
        try:
            json.dump(execute(Browser(connection, target), request), sys.stdout, separators=(",", ":"))
        finally:
            connection.close()


if __name__ == "__main__":
    main()
