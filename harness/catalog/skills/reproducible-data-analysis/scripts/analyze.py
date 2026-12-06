#!/usr/bin/env python3
# Usage: run_skill_script with no arguments. The host binds a scoped dataset and numeric column on stdin.
"""Profile a numeric column, then aggregate it with bounded decimal arithmetic."""
import base64
import csv
import hashlib
import io
import json
import re
import sqlite3
import sys
from decimal import Decimal, getcontext
from statistics import median

LIMIT = 256 * 1024
MAX_ROWS = 20000
getcontext().prec = 80


def unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError()
    return obj


def values(data, spec):
    kind, column = spec["format"], spec["column"]
    if kind == "csv":
        rows = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        header = next(rows)
        if len(header) != len(set(header)) or len(header) > 128:
            raise ValueError()
        index = header.index(column)
        for row in rows:
            if len(row) != len(header):
                raise ValueError()
            yield row[index]
    elif kind == "json":
        rows = json.loads(data, object_pairs_hook=unique_fields, parse_float=Decimal)
        if not isinstance(rows, list):
            raise ValueError()
        for row in rows:
            if not isinstance(row, dict) or len(row) > 128:
                raise ValueError()
            yield row[column]
    elif kind == "sqlite":
        table = spec["table"]
        if not all(re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,62}", name) for name in (table, column)):
            raise ValueError()
        db = sqlite3.connect(":memory:")
        try:
            db.deserialize(data)
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("PRAGMA query_only=ON")
            db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, LIMIT)
            db.setlimit(sqlite3.SQLITE_LIMIT_COLUMN, 128)
            names = db.execute("SELECT name FROM pragma_table_list WHERE type='table' AND name=?", (table,))
            if not names.fetchone() or table.lower().startswith("sqlite_"):
                raise ValueError()
            # Only literal, stored columns from the selected table are eligible.
            columns = db.execute("SELECT name FROM pragma_table_xinfo(?) WHERE hidden=0", (table,))
            if column not in {name for (name,) in columns}:
                raise ValueError()
            for (value,) in db.execute(f'SELECT "{column}" FROM "{table}" LIMIT {MAX_ROWS + 1}'):
                yield value
        finally:
            db.close()
    else:
        raise ValueError()


def analyze(data, spec):
    series = []
    nulls = 0
    for index, value in enumerate(values(data, spec)):
        if index >= MAX_ROWS:
            raise ValueError()
        if value is None or isinstance(value, str) and not value.strip():
            nulls += 1
            continue
        text = str(value).strip()
        if not re.fullmatch(r"[+-]?\d{1,20}(\.\d{1,18})?([Ee][+-]?\d{1,2})?", text, re.ASCII):
            raise ValueError()
        number = Decimal(text)
        if number.adjusted() > 19 or number.as_tuple().exponent < -18:
            raise ValueError()
        series.append(number)
    n = len(series)
    if n == 0:
        raise ValueError()
    ordered = sorted(series)
    q1 = median(ordered[:(n+1)//2])
    q3 = median(ordered[n//2:])
    fence = Decimal("1.5") * (q3 - q1)
    outliers = sum(x < q1 - fence or x > q3 + fence for x in ordered)
    total = sum(series, Decimal(0))
    if total != sum(ordered, Decimal(0)):
        raise ArithmeticError()
    return dict(source_sha256=hashlib.sha256(data).hexdigest(), count=n,
                null_count=nulls, outlier_count=outliers, sum=format(total, "f"),
                min=format(ordered[0], "f"), max=format(ordered[-1], "f"),
                mean=format((total/n).quantize(Decimal("1e-18")), "f"))


if __name__ == "__main__":
    try:
        request = json.loads(sys.stdin.buffer.read(2 * LIMIT), object_pairs_hook=unique_fields)
        content = base64.b64decode(request["dataset"], validate=True)
        if not 0 < len(content) <= LIMIT:
            raise ValueError()
        print(json.dumps(analyze(content, request), separators=(",", ":")))
    except (ValueError, TypeError, LookupError, StopIteration, ArithmeticError, csv.Error, sqlite3.Error):
        sys.exit("invalid or unsupported dataset")
