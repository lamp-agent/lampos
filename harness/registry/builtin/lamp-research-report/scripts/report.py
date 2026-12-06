# Usage: report.py reads {"title": "...", "findings": [{"text": "...", "source": "https://..."}]} from stdin.
import json
import sys
from urllib.parse import urlsplit


def render(data):
    title = data["title"]
    findings = data["findings"]
    if not isinstance(title, str) or not 1 <= len(title.strip()) <= 200:
        raise ValueError("supply a title of 1 to 200 characters")
    if not isinstance(findings, list) or not 1 <= len(findings) <= 50:
        raise ValueError("supply 1 to 50 findings")
    sources = {}
    lines = ["# " + " ".join(title.split()), ""]
    for item in findings:
        text = item["text"]
        url = item["source"]
        if not isinstance(text, str) or not 1 <= len(text.strip()) <= 2000:
            raise ValueError("each finding needs text of 1 to 2000 characters")
        if not isinstance(url, str) or len(url) > 2048 or any(c.isspace() or c in "<>" for c in url):
            raise ValueError("each finding needs a source URL")
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("use an HTTP or HTTPS source URL")
        number = sources.setdefault(url, len(sources) + 1)
        lines.append(f"- {' '.join(text.split())} [{number}]")
    lines.extend(["", "## Sources", ""])
    lines.extend(f"{number}. <{url}>" for url, number in sources.items())
    return {"markdown": "\n".join(lines), "source_count": len(sources)}


try:
    print(json.dumps(render(json.load(sys.stdin)), ensure_ascii=False))
except (KeyError, TypeError, ValueError) as exc:
    sys.exit(f"Invalid report input: {exc}")
