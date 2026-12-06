---
name: lamp-research-report
description: Format supplied findings as a Markdown report with numbered source references.
sandbox: headless
---
Gather the findings and check the sources first. Run scripts/report.py with a JSON
object on stdin. Supply a title and a findings array. Each finding needs a text
field and the HTTP or HTTPS URL of the source supporting it. See
references/input.md for an example. Use the returned markdown in your report.
