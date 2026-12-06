import base64
import io
import subprocess
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

from PIL import Image

import desktop


class ActionsTest(unittest.TestCase):
    def setUp(self):
        self.run_action = Mock(return_value=b"640 480\n")

    def action(self, kind, **fields):
        return desktop.action({"action": kind, **fields}, run=self.run_action)

    def test_pointer_actions_dispatch_fixed_x11_commands(self):
        for kind, args in (
            ("click", ("click", "1")),
            ("double_click", ("click", "--repeat", "2", "--delay", "90", "1")),
            ("right_click", ("click", "3")),
            ("move", ()),
        ):
            with self.subTest(kind=kind):
                self.run_action.reset_mock()
                self.assertEqual(self.action(kind, x=0, y=479), {"ok": True})
                self.assertEqual(self.run_action.call_args_list, [
                    call("getdisplaygeometry"), call("mousemove", "0", "479", *args),
                ])

    def test_out_of_bounds_drag_never_presses_button(self):
        with self.assertRaises(desktop.InvalidRequest):
            self.action("drag", x=0, y=0, to_x=640, to_y=10)
        self.run_action.assert_called_once_with("getdisplaygeometry")

    def test_interrupted_drag_attempts_button_release(self):
        self.run_action.side_effect = [b"640 480", subprocess.TimeoutExpired("xdotool", 5), b""]
        with self.assertRaises(subprocess.TimeoutExpired):
            self.action("drag", x=1, y=2, to_x=100, to_y=200)
        self.assertEqual(self.run_action.call_args_list, [
            call("getdisplaygeometry"),
            call("mousemove", "1", "2", "mousedown", "1", "sleep", "0.03", "mousemove", "50", "101",
                 "sleep", "0.03", "mousemove", "100", "200", "sleep", "0.03", "mouseup", "1"),
            call("mouseup", "1"),
        ])

    def test_scroll_maps_both_axes_to_bounded_wheel_events(self):
        self.action("scroll", x=30, y=20, delta_x=2, delta_y=-3)
        self.run_action.assert_called_with(
            "mousemove", "30", "20", "click", "--delay", "15", "--repeat", "3", "4",
            "click", "--delay", "15", "--repeat", "2", "7",
        )
        self.action("scroll", delta_y=1)
        self.run_action.assert_called_with("click", "--delay", "15", "--repeat", "1", "5")
        for fields in ({"delta_y": 21}, {"delta_y": 2, "x": 1}, {"delta_y": 0}):
            with self.subTest(fields=fields), self.assertRaises(desktop.InvalidRequest):
                self.action("scroll", **fields)

    def test_text_stays_one_literal_argument(self):
        self.action("type", text="--window unicode 文档")
        self.run_action.assert_called_once_with("type", "--clearmodifiers", "--delay", "8", "--",
                                                "--window unicode 文档")
        for value in ("", "\0", "文" * 1500, "文" + "b" * 1400, "\ud800"):
            with self.subTest(value=repr(value)[:30]), self.assertRaises(desktop.InvalidRequest):
                self.action("type", text=value)

    def test_hotkey_and_wait_are_bounded(self):
        self.action("hotkey", keys=["ctrl", "shift", "page_up"])
        self.run_action.assert_called_once_with("key", "--clearmodifiers", "ctrl+shift+Page_Up")
        for keys in (["ctrl+shift+c"], ["ctrl", "ctrl", "c"], ["alt", "F4"], ["ctrl", "f13"]):
            with self.subTest(keys=keys), self.assertRaises(desktop.InvalidRequest):
                self.action("hotkey", keys=keys)
        sleeper = Mock()
        desktop.action({"action": "wait", "duration_ms": 120}, sleep=sleeper)
        sleeper.assert_called_once_with(0.12)
        with self.assertRaises(desktop.InvalidRequest):
            self.action("wait", duration_ms=3001)


class Node:
    def __init__(self, name, role, states, *, children=(), bounds=None):
        self.name = name
        self.role = role
        self.states = states
        self.children = children
        self.childCount = len(children)
        self.bounds = bounds

    def getChildAtIndex(self, index):
        return self.children[index]

    def getState(self):
        return SimpleNamespace(contains=lambda state: state in self.states)

    def getRoleName(self):
        return self.role

    def queryComponent(self):
        if self.bounds is None:
            raise NotImplementedError
        keys = ("x", "y", "width", "height")
        return SimpleNamespace(getExtents=lambda _: SimpleNamespace(**dict(zip(keys, self.bounds))))


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.source = Image.new("RGB", (320, 240), "blue")
        self.grab = Mock(return_value=self.source)
        self.run_x11 = Mock(return_value=b"320 240")
        self.widget = {
            "ref": "@d1", "role": "push button", "name": "Open",
            "bounds": {"x": 120, "y": 80, "width": 90, "height": 80},
        }

    def snapshot(self, accessibility, **options):
        result = desktop.snapshot({"action": "snapshot", **options}, self.run_x11, self.grab, accessibility)
        image = Image.open(io.BytesIO(base64.b64decode(result["data"])))
        self.assertEqual(image.format, "PNG")
        return result, image

    def test_scale_and_overlay_preserve_native_coordinate_system(self):
        accessibility = Mock(return_value={"window_title": "Manager", "widgets": [self.widget]})
        result, image = self.snapshot(accessibility, width=160, annotate_som=True, annotate_grid=True)
        self.assertEqual(image.size, (160, 120))
        self.assertEqual((result["screen_width"], result["screen_height"]), (320, 240))
        self.assertEqual(result["accessibility"]["widgets"], [self.widget])
        self.assertEqual(image.getpixel((60, 55)), (255, 255, 0))
        self.assertEqual(self.source.getpixel((120, 110)), (0, 0, 255))
        accessibility.assert_called_once_with((320, 240))

    def test_no_atspi_still_returns_screenshot(self):
        result, image = self.snapshot(Mock(return_value=None), include_accessibility=True)
        self.assertNotIn("accessibility", result)
        self.assertEqual(image.size, (320, 240))

    def test_summary_contains_only_visible_interactive_metadata(self):
        password = Node("sensitive", "password text", {"focused", "showing"}, bounds=(-3, 7, 20, 15))
        hidden = Node("Hidden", "push button", set(), bounds=(50, 50, 20, 15))
        window = Node("My\n window", "frame", {"active"}, children=(password, hidden))
        root = Node("", "desktop", set(), children=(Node("", "application", set(), children=(window,)),))
        atspi = SimpleNamespace(
            STATE_ACTIVE="active", STATE_SHOWING="showing", STATE_FOCUSED="focused",
            STATE_FOCUSABLE="focusable", DESKTOP_COORDS="desktop",
            Registry=SimpleNamespace(getDesktop=lambda _: root),
        )
        with patch.dict(sys.modules, {"pyatspi": atspi}), patch.dict(desktop.os.environ):
            result = desktop.accessibility_summary((320, 240))
        self.assertEqual(result["window_title"], "My window")
        self.assertEqual(result["widgets"], [{
            "ref": "@d1", "name": "", "role": "password text",
            "bounds": {"x": 0, "y": 7, "width": 17, "height": 15},
        }])
        self.assertEqual(result["focused_control"], result["widgets"][0])


if __name__ == "__main__":
    unittest.main()
