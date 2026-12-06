---
name: reproducible-data-analysis
description: Profile and aggregate one numeric column in a scoped CSV, JSON or SQLite artifact.
sandbox: headless
tools: [read_artifact, run_skill_script, inspect_skill_script]
---
Use the single authorized artifact ID and the requested format and column. CSV needs a header with unique names. JSON needs an array of row objects. SQLite needs a stored table and column with ASCII identifier names and Python 3.11 or newer with sqlite3.deserialize. The limits are 47 KiB, 20,000 rows and one numeric measure. For unsupported data, ask for a smaller normalized input.

Call run_skill_script with exactly {"skill":"reproducible-data-analysis","script":"scripts/analyze.py"}. Omit args, stdin and env. The host supplies the authenticated dataset and request. Never substitute model-generated rows, run arbitrary commands or estimate totals from a preview.

Read the script's profile before describing the result. Distinguish numeric count, null count and outlier count. Blank and null values are excluded from aggregates. Outliers outside the 1.5 interquartile-range fences are flagged and remain in the total. Invalid nonnumeric values fail the computation. The decimal total is independently summed in sorted order. The mean is reported to 18 decimal places. Do not imply greater accuracy than the source measurement.

Report the column, units if known, sample coverage, missing values, outliers, verified sum, minimum, maximum and mean. Use only returned table and SVG references. A failed script or absent dataset requires status FAILED and confidence 0. Never invent output links or successful computations.
