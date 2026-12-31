"""Small synthetic retail ledger and a strict, independent reader for tool output."""

import csv
import io
import random
import re
from collections import defaultdict
from hashlib import sha256

MONTHS = {3: "March", 4: "April", 5: "May"}
REGIONS = ("Bay", "Central", "East", "Highlands", "North", "South", "Valley", "West")
CHANNELS = ("Online", "Store")
INPUT = ("month", "region", "channel", "sales_usd")
OUTPUT = ("month", "region", "previous_usd", "current_usd", "drop_usd")


def digest(data):
    return sha256(data).hexdigest()


def filename(month):
    return f"sales-2026-{month:02}.csv"


def encode(rows):
    buffer = io.StringIO(newline="")
    csv.writer(buffer).writerows(rows)
    return buffer.getvalue().encode("ascii")


def ledger(seed, month, *, broken=False):
    """Save the oracle before we split totals into channels or serialize the CSV."""
    rng = random.Random(f"{seed}/{month}")
    cut = rng.randint(3_000, 9_000)
    losses = [cut + rng.randint(9_001, 15_000), cut + rng.randint(1, 9_000),
              cut, cut, rng.randrange(1, cut), 0, -rng.randrange(1, cut), -cut]
    totals = {}
    rows = []
    for region, drop in zip(rng.sample(REGIONS, len(REGIONS)), losses, strict=True):
        previous = rng.randint(50_000, 200_000)
        current = previous - drop
        totals[region] = [region, previous, current, drop]
        for period, total in ((month - 1, previous), (month, current)):
            web = rng.randrange(1, total)
            for channel, amount in (("Online", web), ("Store", total - web)):
                rows.append((f"2026-{period:02}", region, channel, amount))
    rng.shuffle(rows)
    if broken:
        rows.pop()  # Missing sales must never be interpreted as zero.
    expected = [totals[name] for name in sorted(totals, key=lambda k: (-totals[k][-1], k))[:3]]
    return encode([INPUT, *rows]), expected


def rank(report, month):
    """Used by the local model. Only the text returned by edge_read_file is available."""
    reader = csv.reader(io.StringIO(report, newline=""), strict=True)
    if next(reader, None) != list(INPUT):
        raise ValueError("unexpected header")
    periods = (f"2026-{month-1:02}", f"2026-{month:02}")
    seen = set()
    totals = defaultdict(int)
    for period, region, channel, amount in reader:
        key = (period, region, channel)
        if (period not in periods or region not in REGIONS or channel not in CHANNELS
                or key in seen or not re.fullmatch(r"0|[1-9][0-9]{0,8}", amount)):
            raise ValueError("invalid or duplicate sales row")
        seen.add(key)
        totals[region, period] += int(amount)
    if len(seen) != len(periods) * len(REGIONS) * len(CHANNELS):
        raise ValueError("incomplete comparison")
    ranked = []
    for region in sorted(REGIONS):
        before, after = [totals[region, period] for period in periods]
        if before > after:
            ranked.append([region, before, after, before - after])
    if len(ranked) < 3:
        raise ValueError("fewer than three declining regions")
    ranked.sort(key=lambda row: row[3], reverse=True)
    return {"rows": ranked[:3], "source_sha256": digest(report.encode())}


def brief(month, rows):
    return encode([OUTPUT, *[[f"2026-{month:02}", *row] for row in rows]])
