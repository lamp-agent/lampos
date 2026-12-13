"""Application-level presentation rules are stricter than offline grading."""

import json
import unittest

from creator_loop import handoff_card


class HandoffPreview(unittest.TestCase):
    def test_only_known_routes_and_printable_titles_reach_display(self):
        for route in ("billing", "sales"):
            title = "退款 · #134 ✅"
            text = json.dumps({"route": route, "title": title})
            self.assertEqual(handoff_card(text), {"kind": "handoff_preview", "queue": route, "label": title})

    def test_unusable_records_do_not_get_rendered_or_routed(self):
        for text in (
            'not JSON', '[]', 'null', 'true', '{}', '{"state":"draft"}',
            '{"title":"Duplicate","route":"sales","\\u0072oute":"billing"}',
            '{"title":"Extra field","route":"billing","debug":"something internal"}',
            '{"title":"Wrong route","route":"Billing"}',
            '{"title":"  ","route":"sales"}',
            '{"title":"line1\\nline2","route":"sales"}',
            '{"title":"\\ud800","route":"sales"}',
            '{"title":false,"route":"sales"}',
            '{"title":"test","route":[]}',
            json.dumps({"route": "billing", "title": "a" * 61}),
            "[" * 1600 + "]" * 1600,
        ):
            with self.subTest(text=text[:60]):
                self.assertEqual(handoff_card(text), {"kind": "manual_review"})


if __name__ == "__main__":
    unittest.main()
