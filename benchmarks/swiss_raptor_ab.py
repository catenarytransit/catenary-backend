#!/usr/bin/env python3
"""One real Swiss GTFS/OSM snapshot and a strictly paired production-kernel A/B."""
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
import zipfile

import socal_bus_helpers as bench

OUT = Path("benchmark-results")
WORK = Path("temp/swiss-ab")
FEED = "f-u0-switzerland"
PBF = "https://download.geofabrik.de/europe/switzerland-latest.osm.pbf"
POLY = "https://download.geofabrik.de/europe/switzerland.poly"

def download(url, path, retries=8):
    subprocess.run(["curl", "-fL", "--retry", str(retries), "--retry-all-errors",
                    "--connect-timeout", "60", "--max-time", "2400",
                    "-o", str(path), url], check=True)

def download_swiss_osm(pbf, poly):
    # Keep the extract and its boundary together if either transfer fails.
    try:
        download(POLY, poly, retries=2)
        download(PBF, pbf, retries=2)
        return PBF, POLY
    except subprocess.CalledProcessError as exc:
        print(f"Geofabrik download failed ({exc}), trying OpenStreetMap France",
              file=sys.stderr)
    base = "https://download.openstreetmap.fr"
    poly_url = base + "/polygons/europe/switzerland.poly"
    pbf_url = base + "/extracts/europe/switzerland-latest.osm.pbf"
    download(poly_url, poly)
    download(pbf_url, pbf)
    return pbf_url, poly_url

def prepare():
    from check_swiss_osm import check
    import prepare_socal_test as fixture
    OUT.mkdir(exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    atlas = Path("transitland-atlas")
    manifest = atlas / "feeds/opentransportdata.swiss.dmfr.json"
    document = json.loads(manifest.read_text())
    feed, = [f for f in document["feeds"] if f["id"] == FEED and f["spec"] == "gtfs"]
    url = feed["urls"]["static_current"]
    archive = WORK / "switzerland.zip"
    download(url, archive)
    with zipfile.ZipFile(archive) as z:
        assert {"stops.txt", "trips.txt", "stop_times.txt", "routes.txt"} <= set(z.namelist())
        assert z.testzip() is None
    pbf = WORK / "switzerland.osm.pbf"
    checked = WORK / "switzerland.checked.osm.pbf"
    poly = WORK / "switzerland.poly"
    pbf_url, poly_url = download_swiss_osm(pbf, poly)
    check(pbf, checked, OUT / "osm-validation.json")
    boundary = WORK / "switzerland.geojson"
    fixture.geojson_from_poly(poly, boundary)
    fixture.FEEDS = (FEED,)
    config = Path("routing_regions.toml")
    fixture.prepare(boundary, config, os.environ["DATABASE_URL"], "./transitland-atlas")
    config.write_text(config.read_text().replace("southern-california", "switzerland")
                      .replace("Southern California integration test", "Swiss RAPTOR A/B"))
    # Serve the exact archive to Maple; do not download a second GTFS snapshot.
    feed["urls"]["static_current"] = "http://127.0.0.1:8765/switzerland.zip"
    manifest.write_text(json.dumps(document))
    bench.dump(OUT / "inputs.json", {
        "feed": FEED, "gtfs_url": url, "gtfs_sha256": bench.digest(archive),
        "poly_url": poly_url, "poly_sha256": bench.digest(poly),
        "osm_url": pbf_url, "osm_sha256": bench.digest(pbf),
        "checked_osm_sha256": bench.digest(checked),
        "atlas_revision": subprocess.check_output(["git", "-C", str(atlas), "rev-parse", "HEAD"], text=True).strip(),
        "bus_transfer_meters": 500, "bus_pruning": True,
    })
    bench.run([Path.cwd() / "osr-extract", "--with_platforms=true",
               "-i", checked, "-o", WORK / "osr"], "osr-extract.log", timeout=7200)
    assert (WORK / "osr/routing.bin").stat().st_size > 0

def p95(values):
    return sorted(values)[math.ceil(.95 * len(values)) - 1]

def report():
    variants = {}
    for variant in ("baseline", "optimized"):
        runs = []
        for run in (1, 2):
            rows = [json.loads(line) for line in (OUT / f"{variant}-{run}.jsonl").read_text().splitlines()]
            assert len(rows) == 1000 and {r["id"] for r in rows} == set(range(1000))
            runs.append({r["id"]: r for r in rows})
        variants[variant] = runs
    errors = []
    usable = []
    for i in range(1000):
        rows = [run[i] for runs in variants.values() for run in runs]
        key = lambda r: (r["origin"], r["destination"], r["time"], r["arrive_by"], r["band"])
        if any(key(r) != key(rows[0]) for r in rows):
            errors.append({"id": i, "error": "different query"})
        elif any(r["stats"]["profile_budget_exhausted"] for r in rows):
            errors.append({"id": i, "error": "timeout"})
        elif any(r["frontier"] != rows[0]["frontier"] for r in rows):
            errors.append({"id": i, "error": "frontier mismatch", "frontiers": [r["frontier"] for r in rows]})
        else:
            usable.append(i)
    bench.dump(OUT / "parity-errors.json", errors)
    def summarize(ids):
        if not ids:
            return "no comparable queries"
        times = {v: [statistics.median(run[i]["ns"] for run in runs) for i in ids]
                 for v, runs in variants.items()}
        b, o = times["baseline"], times["optimized"]
        speed = math.exp(statistics.mean(math.log(x / y) for x, y in zip(b, o)))
        return f"{len(ids)} | {statistics.median(b)/1e6:.3f} | {statistics.median(o)/1e6:.3f} | {p95(b)/1e6:.3f} | {p95(o)/1e6:.3f} | {speed:.3f}x"
    lines = ["# Swiss production RAPTOR A/B", "",
             "Same compiled timetable and sidecar; ABBA; 20 warmups per process; query timing excludes imports and index loading.",
             "Station-to-station endpoints, static schedules; forward and arrive-by. Exact departure/arrival/boarding frontiers compared.",
             "", "| Group | Queries | Base median ms | New median ms | Base p95 ms | New p95 ms | Geomean speedup |",
             "|---|---:|---:|---:|---:|---:|---:|",
             "| All | " + summarize(usable) + " |"]
    for band, label in enumerate(("<5 km", "5–20 km", "20–50 km", "50–100 km", "≥100 km")):
        ids = [i for i in usable if variants["baseline"][0][i]["band"] == band]
        lines.append(f"| {label} | " + summarize(ids) + " |")
    lines += ["", "| Work counter | Baseline | Optimized | New/base |", "|---|---:|---:|---:|"]
    for field in ("stop_events_scanned", "transport_lookup_probes", "footpath_edges_examined",
                  "profile_lower_bound_nodes", "profile_lower_bound_edges", "rounds",
                  "profile_lower_bounds_ms", "route_scan_ms", "walking_ms"):
        sums = [sum(run[i]["stats"][field] for run in variants[v] for i in usable)
                for v in ("baseline", "optimized")]
        ratio = sums[1] / sums[0] if sums[0] else 0
        lines.append(f"| {field} | {sums[0]:.3f} | {sums[1]:.3f} | {ratio:.3f} |")
    nonempty = sum(bool(variants["baseline"][0][i]["frontier"]) for i in usable)
    lines += ["", f"Parity errors/timeouts: {len(errors)}. Nonempty matched queries: {nonempty}."]
    text = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text)
    print(text)
    assert not errors and len(usable) == 1000 and nonempty >= 800, "correctness or fixture coverage gate failed"
    b = [statistics.median(run[i]["ns"] for run in variants["baseline"]) for i in usable]
    o = [statistics.median(run[i]["ns"] for run in variants["optimized"]) for i in usable]
    speed = math.exp(statistics.mean(math.log(x/y) for x,y in zip(b,o)))
    assert speed >= 1.05, f"speedup {speed:.3f}x below 1.05x"
    assert p95(o) <= p95(b) * 1.05, "p95 regression > 5%"

if __name__ == "__main__":
    {"prepare": prepare, "report": report}[sys.argv[1]]()
