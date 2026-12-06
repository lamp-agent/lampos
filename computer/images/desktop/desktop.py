"""Bounded X11 input and observation inside a personal desktop guest."""

import base64
import io
import json
import os
import re
import subprocess
import sys
import time

from PIL import Image, ImageDraw, ImageGrab


MAX_REQUEST_BYTES = 32 << 10
MAX_PNG_BYTES = 4 << 20
MAX_SCREEN_SIDE = 8192
MAX_SCREEN_PIXELS = 16 << 20
MAX_OUTPUT_SIDE = 4096
MAX_WIDGETS = 80
DESKTOP_BUS = "unix:path=/tmp/lamp-xdg/bus"
MODIFIERS = {"ctrl": "ctrl", "shift": "shift", "alt": "alt", "super": "Super_L"}
SPECIAL_KEYS = {
    "enter": "Return", "tab": "Tab", "escape": "Escape", "backspace": "BackSpace",
    "delete": "Delete", "home": "Home", "end": "End", "page_up": "Page_Up",
    "page_down": "Page_Down", "left": "Left", "right": "Right", "up": "Up",
    "down": "Down", "space": "space", "insert": "Insert",
}
WIDGET_ROLES = {
    "check box", "check menu item", "combo box", "entry", "icon", "link",
    "list item", "menu", "menu item", "page tab", "password text", "push button",
    "radio button", "radio menu item", "scroll bar", "slider", "spin button",
    "table cell", "text", "toggle button", "tree item",
}


class InvalidRequest(ValueError):
    pass


def integer(request, name, low, high, default=None):
    value = request.get(name, default)
    if type(value) is not int or not low <= value <= high:
        raise InvalidRequest(name)
    return value


def boolean(request, name):
    value = request.get(name, False)
    if type(value) is not bool:
        raise InvalidRequest(name)
    return value


def fields(request, *allowed):
    if set(request).difference(("action", *allowed)):
        raise InvalidRequest("unexpected fields")


def xdotool(*args):
    return subprocess.run(
        ["/usr/bin/xdotool", *args], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        timeout=13 if args[0] == "type" else 2, check=True,
    ).stdout


def geometry(run=xdotool):
    values = run("getdisplaygeometry").split()
    if len(values) != 2 or any(not value.isdigit() for value in values):
        raise OSError("invalid X11 screen geometry")
    width, height = map(int, values)
    if (not 1 <= width <= MAX_SCREEN_SIDE or not 1 <= height <= MAX_SCREEN_SIDE
            or width * height > MAX_SCREEN_PIXELS):
        raise OSError("X11 screen geometry exceeds limits")
    return width, height


def point(request, size, x="x", y="y"):
    return str(integer(request, x, 0, size[0] - 1)), str(integer(request, y, 0, size[1] - 1))


def hotkey(keys):
    if (not isinstance(keys, list) or not 1 <= len(keys) <= 4
            or not all(isinstance(key, str) for key in keys)):
        raise InvalidRequest("keys")
    modifiers, key = keys[:-1], keys[-1]
    if len(set(modifiers)) != len(modifiers) or any(modifier not in MODIFIERS for modifier in modifiers):
        raise InvalidRequest("key modifiers")
    if key in SPECIAL_KEYS:
        symbol = SPECIAL_KEYS[key]
    elif re.fullmatch(r"[a-z0-9]|f(?:[1-9]|1[0-2])", key):
        symbol = key.upper() if len(key) > 1 else key
    else:
        raise InvalidRequest("key")
    return "+".join([*(MODIFIERS[modifier] for modifier in modifiers), symbol])


def action(request, run=xdotool, sleep=time.sleep):
    kind = request["action"]
    if kind == "wait":
        fields(request, "duration_ms")
        sleep(integer(request, "duration_ms", 1, 3000) / 1000)
    elif kind == "type":
        fields(request, "text")
        value = request.get("text")
        if (not isinstance(value, str) or not value or "\0" in value
                or any(0xD800 <= ord(char) <= 0xDFFF for char in value)
                or len(value.encode("utf-8")) > 4096
                or not value.isascii() and len(value) > 1400):
            raise InvalidRequest("text")
        # A small delay lets X11 clients observe temporary Unicode key mappings.
        run("type", "--clearmodifiers", "--delay", "0" if value.isascii() else "8", "--", value)
    elif kind == "hotkey":
        fields(request, "keys")
        run("key", "--clearmodifiers", hotkey(request.get("keys")))
    elif kind == "scroll":
        fields(request, "x", "y", "delta_x", "delta_y")
        dx = integer(request, "delta_x", -20, 20, 0)
        dy = integer(request, "delta_y", -20, 20, 0)
        if dx == dy == 0:
            raise InvalidRequest("scroll delta")
        args = []
        if "x" in request or "y" in request:
            args.extend(("mousemove", *point(request, geometry(run))))
        if dy:
            args.extend(("click", "--delay", "15", "--repeat", str(abs(dy)), "4" if dy < 0 else "5"))
        if dx:
            args.extend(("click", "--delay", "15", "--repeat", str(abs(dx)), "6" if dx < 0 else "7"))
        run(*args)
    elif kind == "drag":
        fields(request, "x", "y", "to_x", "to_y")
        size = geometry(run)
        start = point(request, size)
        end = point(request, size, "to_x", "to_y")
        midpoint = [str((int(first) + int(last)) // 2) for first, last in zip(start, end)]
        try:
            run("mousemove", *start, "mousedown", "1", "sleep", "0.03", "mousemove", *midpoint,
                "sleep", "0.03", "mousemove", *end, "sleep", "0.03", "mouseup", "1")
        except (OSError, subprocess.SubprocessError):
            try:
                run("mouseup", "1")
            except (OSError, subprocess.SubprocessError):
                pass
            raise
    elif kind in ("click", "double_click", "right_click", "move"):
        fields(request, "x", "y")
        command = {
            "click": ("click", "1"), "right_click": ("click", "3"), "move": (),
            "double_click": ("click", "--repeat", "2", "--delay", "90", "1"),
        }[kind]
        run("mousemove", *point(request, geometry(run)), *command)
    else:
        raise InvalidRequest("action")
    return {"ok": True}


def label(text):
    return " ".join(text[:160].split())


def accessibility_summary(size):
    # Only consult the guest's desktop bus. Missing or stalled providers are optional.
    os.environ.setdefault("DBUS_SESSION_BUS_ADDRESS", DESKTOP_BUS)
    import pyatspi

    desktop = pyatspi.Registry.getDesktop(0)
    active = None
    for app in children(desktop):
        for candidate in children(app):
            if candidate.getState().contains(pyatspi.STATE_ACTIVE):
                active = candidate
                break
        if active is not None:
            break
    if active is None:
        return None
    summary = {"window_title": label(active.name or ""), "widgets": []}
    queue = [(node, 1) for node in reversed(list(children(active)))]
    for _ in range(512):
        if not queue or len(summary["widgets"]) == MAX_WIDGETS:
            break
        node, depth = queue.pop()
        state = node.getState()
        if not state.contains(pyatspi.STATE_SHOWING):
            continue
        role = node.getRoleName()
        focused = state.contains(pyatspi.STATE_FOCUSED)
        if role in WIDGET_ROLES or focused or state.contains(pyatspi.STATE_FOCUSABLE):
            try:
                rect = node.queryComponent().getExtents(pyatspi.DESKTOP_COORDS)
            except NotImplementedError:
                rect = None
            if rect:
                x, y = max(0, rect.x), max(0, rect.y)
                width = min(size[0], rect.x + rect.width) - x
                height = min(size[1], rect.y + rect.height) - y
                if width > 0 and height > 0:
                    widget = {
                        "ref": f"@d{len(summary['widgets']) + 1}", "role": label(role),
                        "name": "" if role == "password text" else label(node.name or ""),
                        "bounds": {"x": x, "y": y, "width": width, "height": height},
                    }
                    summary["widgets"].append(widget)
                    if focused:
                        summary["focused_control"] = widget
        if depth < 16 and len(queue) < 512:
            queue.extend((child, depth + 1) for child in reversed(list(children(node))))
    return summary


def children(node):
    for index in range(min(node.childCount, 64)):
        child = node.getChildAtIndex(index)
        if child is not None:
            yield child


def read_accessibility(size):
    try:
        result = subprocess.run(
            [sys.executable, "-I", os.path.abspath(__file__), "--accessibility", *map(str, size)],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=1.5, check=True,
        )
        return json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def annotate(image, size, grid, widgets):
    draw = ImageDraw.Draw(image)
    scale_x, scale_y = image.width / size[0], image.height / size[1]

    def mark(x, y, text, color):
        left, top, right, bottom = draw.textbbox((x, y), text)
        draw.rectangle((left - 1, top - 1, right + 1, bottom + 1), fill=color)
        draw.text((x, y), text, fill="black")

    if grid:
        step = max(100, max(size) // 800 * 100)
        for x in range(0, size[0], step):
            for y in range(0, size[1], step):
                px, py = round(x * scale_x), round(y * scale_y)
                draw.line((px - 5, py, px + 5, py), fill="black", width=3)
                draw.line((px, py - 5, px, py + 5), fill="black", width=3)
                draw.point((px, py), fill="white")
                mark(px + 3, py + 2, f"{x},{y}", "white")
    boxes = []
    for widget in widgets:
        bounds = widget["bounds"]
        x, y = bounds["x"], bounds["y"]
        left, top = round(x * scale_x), round(y * scale_y)
        right = round((x + bounds["width"]) * scale_x) - 1
        bottom = round((y + bounds["height"]) * scale_y) - 1
        if right > left and bottom > top:
            boxes.append((left, top, right, bottom, widget["ref"][1:]))
    # Paint large containers first so small child widgets stay legible.
    for left, top, right, bottom, ref in sorted(
        boxes, key=lambda box: (box[2] - box[0]) * (box[3] - box[1]), reverse=True,
    ):
        draw.rectangle((left, top, right, bottom), outline="black", width=3)
        draw.rectangle((left, top, right, bottom), outline="yellow", width=1)
        mark(left + 2, top + 1, f"[{ref}]", "yellow")


def png_data(image):
    result = io.BytesIO()
    image.save(result, format="PNG")
    if result.tell() > MAX_PNG_BYTES:
        result = io.BytesIO()
        image.quantize(colors=256).save(result, format="PNG")
    if result.tell() > MAX_PNG_BYTES:
        raise OSError("desktop screenshot exceeds byte limit")
    return base64.b64encode(result.getbuffer()).decode("ascii")


def snapshot(request, run=xdotool, grab=ImageGrab.grab, get_accessibility=read_accessibility):
    fields(request, "width", "height", "include_accessibility", "annotate_grid", "annotate_som")
    width = integer(request, "width", 1, MAX_OUTPUT_SIDE, MAX_OUTPUT_SIDE)
    height = integer(request, "height", 1, MAX_OUTPUT_SIDE, MAX_OUTPUT_SIDE)
    grid = boolean(request, "annotate_grid")
    som = boolean(request, "annotate_som")
    include_accessibility = boolean(request, "include_accessibility")
    size = geometry(run)
    # Passing a display explicitly disables ImageGrab's external screenshot fallbacks.
    image = grab(xdisplay=os.environ.get("DISPLAY", ":1")).convert("RGB")
    if image.size != size:
        raise OSError("X11 screen resized during capture")
    accessibility = get_accessibility(size) if include_accessibility or som else None
    if "width" in request or "height" in request:
        image.thumbnail((width, height), Image.Resampling.LANCZOS)
    if grid or som:
        annotate(image, size, grid, accessibility["widgets"] if som and accessibility else [])
    result = {
        "data": png_data(image), "mime_type": "image/png", "width": image.width, "height": image.height,
        "screen_width": size[0], "screen_height": size[1],
    }
    if accessibility is not None:
        result["accessibility"] = accessibility
    return result


def main():
    if len(sys.argv) == 4 and sys.argv[1] == "--accessibility":
        try:
            print(json.dumps(accessibility_summary(tuple(map(int, sys.argv[2:])))))
        except Exception:
            # GTK may be absent or an app may disconnect while being traversed.
            return 1
        return 0
    if len(sys.argv) != 1:
        return 2
    try:
        data = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
        if len(data) > MAX_REQUEST_BYTES:
            return 2
        request = json.loads(data)
        if not isinstance(request, dict) or not isinstance(request.get("action"), str):
            return 2
        handler = snapshot if request["action"] == "snapshot" else action
        print(json.dumps(handler(request), separators=(",", ":")))
    except (ValueError, RecursionError):
        return 2
    except (OSError, subprocess.SubprocessError):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
