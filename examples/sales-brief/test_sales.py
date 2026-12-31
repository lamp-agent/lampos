"""Fast data checks. Run demo.py to exercise the authenticated service paths."""

import csv
import io
import unittest

from sales import MONTHS, OUTPUT, brief, digest, encode, ledger, rank


class SalesTests(unittest.TestCase):
    def test_each_ledger_matches_original_totals(self):
        winners = set()
        for seed in range(64):
            for month in MONTHS:
                raw, expected = ledger(seed, month)
                result = rank(raw.decode(), month)
                self.assertEqual(result, {"rows": expected, "source_sha256": digest(raw)})
                winners.add(expected[0][0])
                data = brief(month, result["rows"])
                rows = list(csv.reader(io.StringIO(data.decode())))
                self.assertEqual(rows[0], list(OUTPUT))
                self.assertEqual(rows[1:], [[f"2026-{month:02}", name, str(before), str(after), str(change)]
                                            for name, before, after, change in expected])
        self.assertGreater(len(winners), 1)

    def test_untrusted_file_cannot_supply_a_partial_or_unsafe_result(self):
        raw, _ = ledger(99, 4)
        rows = list(csv.reader(io.StringIO(raw.decode())))
        cases = {
            "missing": rows[:-1],
            "duplicate": [*rows[:-1], rows[1]],
            "unknown column": [[*rows[0], "extra"], *rows[1:]],
            "formula": [rows[0], [rows[1][0], "=2+3", *rows[1][2:]], *rows[2:]],
            "negative": [rows[0], [*rows[1][:3], "-40"], *rows[2:]],
            "oversized": [rows[0], [*rows[1][:3], "1000000000"], *rows[2:]],
            "flat sales": [rows[0], *[[*r[:3], "100"] for r in rows[1:]]],
        }
        for name, altered in cases.items():
            with self.subTest(name=name), self.assertRaises(ValueError):
                rank(encode(altered).decode(), 4)
        with self.assertRaises(ValueError):
            rank(raw.decode(), 5)


if __name__ == "__main__":
    unittest.main()
