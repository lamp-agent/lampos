"""Preflight JSON references and the restricted creator schema dialect."""

from __future__ import annotations

import json
from typing import Any


def _require(ok: bool) -> None:
    if not ok:
        raise ValueError("Invalid inline grading schema")


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    # Compare decoded names so "type" and "\u0074ype" conflict.
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON field")
    return result


def _reject_non_json_number(_: str) -> None:
    raise ValueError("Non-JSON numeric constant")


def _decimal_key(token: str) -> tuple[str, int]:
    """Tuples distinguish numbers from JSON strings, booleans and arrays."""
    coefficient, _, exponent = token.lower().partition("e")
    whole, _, fraction = coefficient.lstrip("-").partition(".")
    digits = (whole + fraction).lstrip("0")
    if not digits:
        return "0", 0
    significant = digits.rstrip("0")
    scale = int(exponent or "0") + len(digits) - len(significant) - len(fraction)
    return ("-" if token.startswith("-") else "") + significant, scale


def check_json_answer(raw: str, *, compare_numbers: bool = False) -> Any:
    """Never round a decimal or expand its exponent during local validation."""
    number = _decimal_key if compare_numbers else str
    value = json.loads(raw, object_pairs_hook=_object, parse_int=number, parse_float=number,
                       parse_constant=_reject_non_json_number)

    def visit(item: Any, depth: int) -> None:
        if isinstance(item, str):
            item.encode("utf-8")  # Includes strings decoded from JSON escapes.
        elif isinstance(item, (dict, list)):
            if depth >= 32:
                raise ValueError("Too many nested JSON containers")
            if isinstance(item, dict):
                for name in item:
                    name.encode("utf-8")
                item = item.values()
            for child in item:
                visit(child, depth + 1)

    visit(value, 0)
    return value


def _not_integer(_: str) -> None:
    raise ValueError("Schema numbers must be integer literals")


def _bounds(node: dict, low: str, high: str, floor: int, ceiling: int) -> tuple[int, int]:
    start, end = node.get(low, floor), node.get(high, ceiling)
    _require(type(start) is int and type(end) is int and floor <= start <= end <= ceiling)
    return start, end


def _check_string(node: dict) -> None:
    _require(not node.keys() - {"type", "minLength", "maxLength", "const", "enum"})
    start, end = _bounds(node, "minLength", "maxLength", 0, 4096)
    if "const" in node:
        _require("enum" not in node)
        values = [node["const"]]
    elif "enum" in node:
        values = node["enum"]
        _require(isinstance(values, list) and 1 <= len(values) <= 32)
    else:
        return
    for value in values:
        _require(isinstance(value, str) and start <= len(value) <= end)
        value.encode("utf-8")  # Reject unpaired surrogates decoded from escapes.
    _require(len(set(values)) == len(values))


def check_schema(raw: str) -> None:
    """Validate only. Preserve the original string for publication and retries."""
    try:
        root = json.loads(raw, object_pairs_hook=_object, parse_float=_not_integer, parse_constant=_not_integer)
    except (ValueError, RecursionError):
        raise ValueError("Invalid grading schema JSON") from None
    _require(isinstance(root, dict) and root.get("type") == "object")
    count = 0

    def visit(node: Any, depth: int) -> None:
        nonlocal count
        count += 1
        _require(isinstance(node, dict) and depth <= 5 and count <= 64)
        kind = node.get("type")
        if kind == "object":
            _require(node.keys() == {"type", "properties", "required", "additionalProperties"}
                     and node["additionalProperties"] is False)
            fields, required = node["properties"], node["required"]
            _require(isinstance(fields, dict) and 1 <= len(fields) <= 32)
            _require(isinstance(required, list) and 1 <= len(required) <= len(fields)
                     and all(isinstance(key, str) and key in fields for key in required)
                     and len(set(required)) == len(required))
            for name, child in fields.items():
                _require(name == name.strip() and "\0" not in name and 1 <= len(name.encode("utf-8")) <= 80)
                visit(child, depth + 1)
        elif kind == "array":
            _require(not node.keys() - {"type", "items", "minItems", "maxItems"} and "maxItems" in node)
            _, maximum = _bounds(node, "minItems", "maxItems", 0, 64)
            _require(maximum > 0)
            visit(node.get("items"), depth + 1)
        elif kind == "string":
            _check_string(node)
        elif kind == "boolean":
            _require(not node.keys() - {"type", "const"} and type(node.get("const", False)) is bool)
        elif kind in ("integer", "number"):
            _require(not node.keys() - {"type", "minimum", "maximum"})
            _bounds(node, "minimum", "maximum", -1_000_000_000, 1_000_000_000)
        else:
            raise ValueError("Unsupported grading schema type")

    visit(root, 1)
