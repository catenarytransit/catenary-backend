#!/usr/bin/env python3
"""Report paired compilation/storage and query performance; gate on parity."""
import json
import math
import os
from pathlib import Path
import statistics

out = Path("benchmark-results")
metrics = {v: json.loads((out / f"{v}-calendar.json").read_text())
           for v in ("baseline", "candidate")}
a, b = metrics.values()
lines = ["# Gentian calendar compression A/B", "",
         "Identical downloaded Swiss GTFS and OSM snapshots; independently compiled against the base and candidate revisions.",
         "", "| Metric | Baseline | Candidate | Change |", "|---|---:|---:|---:|"]
for k in ("transports", "routes", "trip_ranges", "active_instances", "unique_calendars",
          "timetable_bytes", "routing_index_bytes", "identity_bytes",
          "dense_mask_payload_bytes", "retained_mask_payload_bytes"):
    lines.append(f"| {k} | {a[k]:,} | {b[k]:,} | {(b[k]/max(a[k],1)-1)*100:+.2f}% |")
for variant in metrics:
    # GNU time -f; the compiler phase includes index and OSR build.
    elapsed, rss = (out / f"{variant}-compile.time").read_text().split()
    metrics[variant]["compile_elapsed_s"] = float(elapsed)
    metrics[variant]["compile_peak_rss_kib"] = int(rss)
for k in ("compile_elapsed_s", "compile_peak_rss_kib"):
    lines.append(f"| {k} | {a[k]:,.2f} | {b[k]:,.2f} | {(b[k]/max(a[k],1)-1)*100:+.2f}% |")
errors = []
for k in ("logical_schedule_hash", "trip_ranges", "active_instances", "first_utc_day", "day_count"):
    if a[k] != b[k]:
        errors.append(f"logical schedule mismatch: {k}")
runs = {}
for variant in metrics:
    runs[variant] = [dict((r["id"], r) for r in map(json.loads,
        (out / f"{variant}-{i}.jsonl").read_text().splitlines())) for i in (1, 2)]
count = int(os.environ.get("SWISS_QUERY_COUNT", "100"))
times = {v: [] for v in metrics}
nonempty = 0
for i in range(count):
    rows = [run[i] for v in metrics for run in runs[v]]
    fields = ("origin", "destination", "time", "arrive_by", "frontier")
    if any(any(r[f] != rows[0][f] for f in fields) for r in rows):
        errors.append(f"query {i}: endpoint/time/frontier mismatch")
    elif any(r["stats"]["profile_budget_exhausted"] for r in rows):
        errors.append(f"query {i}: timeout")
    else:
        nonempty += bool(rows[0]["frontier"])
        for v in metrics:
            times[v].append(statistics.median(run[i]["ns"] for run in runs[v])/1e6)
lines += ["", f"Query parity errors: {len(errors)}; nonempty matched queries: {nonempty}/{count}.",
          "", "| Query metric (ABBA) | Baseline | Candidate |", "|---|---:|---:|"]
if times["baseline"]:
    for label, f in (("Median ms", statistics.median),
                     ("p95 ms", lambda x: sorted(x)[math.ceil(.95*len(x))-1])):
        lines.append(f"| {label} | {f(times['baseline']):.3f} | {f(times['candidate']):.3f} |")
    lines.append(f"| Geomean speedup | 1.000× | {math.exp(statistics.mean(math.log(x/y) for x,y in zip(times['baseline'],times['candidate']))):.3f}× |")
for v in metrics:
    vals = [int((out/f"{v}-{i}.rss").read_text()) for i in (1,2)]
    lines.append(f"\n{v} peak query RSS (KiB): {vals}.")
lines += ["", "Logical schedules include source/feed/trip ID, route, ordered stops, exact-second timing, and original active-day bitmap."]
report = "\n".join(lines)+"\n"
(out/"summary.md").write_text(report)
(out/"parity-errors.json").write_text(json.dumps(errors, indent=2))
(out/"metrics.json").write_text(json.dumps(metrics, indent=2))
print(report)
if os.environ.get("GITHUB_STEP_SUMMARY"):
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
        f.write(report)
assert not errors, errors[:20]
assert nonempty >= count // 2, "insufficient usable queries"
