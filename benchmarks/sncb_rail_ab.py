#!/usr/bin/env python3
"""Prepare one immutable SNCB archive and compare uncached Birch MVT results."""
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
import zipfile

OUT = Path("benchmark-results")
WORK = Path("temp/sncb-ab")

def prepare():
    OUT.mkdir(exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    manifest = Path("transitland-atlas/feeds/sncb.dmfr.json")
    doc = json.loads(manifest.read_text())
    feed, = [f for f in doc["feeds"] if f["id"] == "f-sncb"]
    url = feed["urls"]["static_current"]
    archive = WORK / "sncb.zip"
    subprocess.run(["curl", "-fL", "--retry", "5", "--retry-all-errors", "-o", str(archive), url], check=True)
    with zipfile.ZipFile(archive) as z:
        assert {"stops.txt", "shapes.txt", "trips.txt", "routes.txt", "stop_times.txt"} <= set(z.namelist())
        assert z.testzip() is None
    with archive.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    (OUT / "input.json").write_text(json.dumps({"url": url, "sha256": digest}, indent=2))
    feed["urls"]["static_current"] = "http://127.0.0.1:8765/sncb.zip"
    # Preserve the real feed definition but exclude unrelated downloads.
    doc["feeds"] = [feed]
    for operator in doc.get("operators", []):
        operator["associated_feeds"] = [x for x in operator.get("associated_feeds", []) if x["feed_onestop_id"] == "f-sncb"]
    fixture = WORK / "atlas/feeds"
    fixture.mkdir(parents=True, exist_ok=True)
    (fixture / manifest.name).write_text(json.dumps(doc))
    def tile(lon, lat, z):
        n = 2**z
        return int((lon+180)/360*n), int((1-math.asinh(math.tan(math.radians(lat)))/math.pi)/2*n)
    coords = set()
    for z in range(5, 11):
        west, south = tile(2.45, 49.45, z)
        east, north = tile(6.45, 51.6, z)
        coords.update((z,x,y) for x in range(west,east+1) for y in range(north,south+1))
    (OUT / "tiles.csv").write_text("\n".join(",".join(map(str,t)) for t in sorted(coords))+"\n")

def report():
    rows = {}
    for variant in ("baseline","candidate"):
        rows[variant] = json.loads((OUT/f"{variant}-tiles.json").read_text())
    def keyed(data):
        return {(r["z"],r["x"],r["y"],r["round"]):r for r in data}
    a,b = map(keyed, rows.values())
    assert a.keys() == b.keys() and a
    assert len(a) == len(rows["baseline"]) == len(rows["candidate"])
    assert all((a[k]["features"] > 0) == (b[k]["features"] > 0) for k in a), "nonempty tile coverage differs"
    def p95(xs):
        return sorted(xs)[math.ceil(.95*len(xs))-1]
    lines = ["# SNCB parallel corridor A/B", "", "Identical GTFS archive and tile coordinates; 1 warmup + 3 measured runs per tile; native Birch encoder, no tile cache. Latencies include SQL round trip but not HTTP/network or client rendering.", "", "| Zoom | Tiles | Baseline bytes | Candidate bytes | Baseline features | Candidate features | Baseline p50 ms | Candidate p50 ms | Baseline p95 ms | Candidate p95 ms |", "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for z in [*range(5,11), "All"]:
        ks = [k for k in a if z == "All" or k[0] == z]
        if not ks:
            continue
        once = [k for k in ks if k[3] == 1]
        aa,bb = [[d[k]["ns"]/1e6 for k in ks] for d in (a,b)]
        lines.append(f"| {z} | {len(once)} | {sum(a[k]['bytes'] for k in once)} | {sum(b[k]['bytes'] for k in once)} | {sum(a[k]['features'] for k in once)} | {sum(b[k]['features'] for k in once)} | {statistics.median(aa):.3f} | {statistics.median(bb):.3f} | {p95(aa):.3f} | {p95(bb):.3f} |")
    lines += ["", "Corridor counts and route coverage: see baseline/candidate-corridors.csv; ingestion resource usage and fallback counters are in the Maple logs."]
    text = "\n".join(lines)+"\n"
    (OUT/"summary.md").write_text(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text)
    print(text)

if __name__ == "__main__":
    {"prepare": prepare, "report": report}[sys.argv[1]]()
