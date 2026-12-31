"""Write verified local downloads and checksums to a self-contained report directory."""

import json
from html import escape

from sales import MONTHS, digest

STYLES = """
*{box-sizing:border-box}
body{margin:0;background:#f4f5f0;color:#12283d;font:16px/1.55 system-ui,sans-serif}
main{width:min(1120px,92vw);margin:auto;padding:3rem 0}
p,h1,h2{margin:0 0 1rem}
h1{font-size:clamp(2rem,5vw,3.8rem);line-height:1.05;letter-spacing:-.045em}
h2{font-size:1.8rem;letter-spacing:-.035em}
small{display:block;color:#176555;font-weight:700;letter-spacing:.11em;text-transform:uppercase}
small.brand{text-transform:none}
article{display:grid;grid-template-columns:35fr 65fr;background:white;border:1px solid #d8e0de;
 border-radius:20px;overflow:hidden;margin:1.6rem 0;box-shadow:0 4px 14px #1232}
aside{background:#12283d;color:#e5efff;padding:1.4rem}
aside small{color:#71e9c5}
img,audio{display:block;width:100%;margin:.35rem 0 1rem}
audio{height:40px}
section{padding:2rem;min-width:0}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th,td{padding:.7rem 0;text-align:right;border-bottom:1px solid #d8e0de}
th:first-child,td:first-child{text-align:left}
td:last-child{font-weight:700;color:#ad3c21}
a{color:#135f58}
a.download{display:inline-block;margin:1.4rem 0 .6rem;padding:.65rem 1.1rem;
 background:#47e4b5;color:#12283d;border-radius:50px;font-weight:650;text-decoration:none}
code{display:block;overflow-wrap:anywhere;color:#526670;font-size:.79rem}
footer{color:#45596b}
@media(max-width:780px){article{display:block}section{padding:1.1rem}table{font-size:.85rem}}
"""


def panel(item):
    label = item["case"]
    title = f"{MONTHS[item['month']]} 2026" if item["month"] else "No month selected"
    if "rows" in item:
        leader, previous, _, drop = item["rows"][0]
        total = sum(row[3] for row in item["rows"])
        body = "".join(f"<tr><td>{escape(r)}</td><td>&#36;{old:,}</td><td>&#36;{new:,}</td><td>&#36;{loss:,}</td></tr>"
                       for r, old, new, loss in item["rows"])
        result = f"""
        <p><strong>{escape(leader)}</strong> had the largest drop, down {drop / previous:.1%} from the
        prior month. Combined store and online sales fell by &#36;{total:,} across these three regions.</p>
        <table><thead><tr><th>Region</th><th>Prior</th><th>Current</th><th>Drop</th></tr></thead>
        <tbody>{body}</tbody></table>
        <a class="download" href="{label}/brief.csv" download="{label}-brief.csv">Download CSV</a>
        <code>SHA-256 {item["files"]["brief.csv"]}</code>"""
    else:
        result = f"<p>{escape(item['reason'])}</p>"
    if proof := item.get("handoff"):
        result += f"""
        <details>
          <summary>Check the confirmed task</summary>
          <p>Call event {proof['source_seq_no']} was confirmed at {escape(proof['confirmed_at'])}.
          The answer is event {proof['result_seq_no']} in the report session.</p>
          <code>Task {escape(proof['run_id'])}</code>
          <code>Reviewed action {escape(proof['action_hash'])}</code>
        </details>"""
    return f"""
    <article>
      <aside>
        <img src="{label}/screen.jpg" alt="{title}">
        <small>Voice request</small>
        <audio aria-label="Voice request" controls preload="none" src="{label}/request.wav"></audio>
        <small>Spoken reply</small>
        <audio aria-label="Spoken reply" controls preload="none" src="{label}/reply.wav"></audio>
        {escape(item["reply"])}
      </aside>
      <section>
        <small>{escape(item["status"])}</small>
        <h2>{title}</h2>
        {result}
      </section>
    </article>"""


def save(output, seed, cases, command):
    output.mkdir(mode=0o700)
    items = []
    for item, files in cases:
        folder = output / item["case"]
        folder.mkdir(mode=0o700)
        for name, data in files.items():
            (folder / name).write_bytes(data)
        items.append({**item, "files": {name: digest(data) for name, data in files.items()}})
    manifest = {"seed": seed, "synthetic": True, "outbox_events": 0, "cases": items}
    (output / "receipts.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    html = f"""<!doctype html>
<html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy"
 content="default-src 'none'; img-src 'self'; media-src 'self'; style-src 'unsafe-inline'; base-uri 'none'">
<title>LampOS · Regional sales brief</title><style>{STYLES}</style>
<main>
<small class="brand">LampOS &nbsp; / &nbsp; Synthetic retail demo &nbsp; / &nbsp; Seed {seed}</small>
<h1>Regional sales brief</h1>
<p>“{escape(command)}.”</p>
<p>The highlighted month selects the report. Each approved read uses one temporary file.
LampOS disconnects the device before the client publishes the brief.</p>
{''.join(map(panel, items))}
<footer>Recordings and CSVs are local copies. <a href="receipts.json">Review confirmations, file digests and outcomes</a></footer>
</main></html>"""
    (output / "index.html").write_text(html, encoding="utf-8")
