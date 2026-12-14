#!/usr/bin/env python3
"""Prepare one immutable SNCB archive and compare uncached Birch MVT results."""
import csv
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import shutil
import statistics
import subprocess
import sys
import zipfile

OUT = Path("benchmark-results")
WORK = Path("temp/sncb-ab")

def download(url, path):
    subprocess.run(["curl", "-fL", "--retry", "5", "--retry-all-errors",
                    "--connect-timeout", "60", "-o", str(path), url], check=True)

def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def has_shapes(directory):
    shapes = directory / "shapes.txt"
    if not shapes.is_file():
        return False
    ids = set()
    with shapes.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        if not {"shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"} <= set(reader.fieldnames or []):
            return False
        for row in reader:
            if row.get("shape_id"):
                ids.add(row["shape_id"])
    if not ids:
        return False
    with (directory / "trips.txt").open(encoding="utf-8-sig", newline="") as f:
        return any(row.get("shape_id") in ids for row in csv.DictReader(f))

def prepare():
    OUT.mkdir(exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    manifest = Path("transitland-atlas/feeds/sncb.dmfr.json")
    doc = json.loads(manifest.read_text())
    feed, = [f for f in doc["feeds"] if f["id"] == "f-sncb"]
    url = feed["urls"]["static_current"]
    source = WORK / "sncb-original.zip"
    archive = WORK / "sncb.zip"
    download(url, source)
    fixture_dir = WORK / "gtfs"
    if fixture_dir.exists():
        shutil.rmtree(fixture_dir)
    fixture_dir.mkdir()
    # The published SNCB release is zipped as sncb_gtfs/*.txt, not *.txt.
    # Find the unique directory containing the core GTFS tables and flatten
    # that directory only; never extract untrusted paths directly.
    required = {"stops.txt", "trips.txt", "routes.txt", "stop_times.txt", "agency.txt"}
    with zipfile.ZipFile(source) as z:
        assert z.testzip() is None, "corrupt SNCB archive"
        roots = {}
        for entry in z.infolist():
            if not entry.is_dir():
                p = PurePosixPath(entry.filename)
                roots.setdefault(p.parent, []).append(entry)
        matches = [(root, entries) for root, entries in roots.items()
                   if required <= {PurePosixPath(e.filename).name for e in entries}]
        assert len(matches) == 1, f"Expected one GTFS root, found {len(matches)}; archive entries: {z.namelist()[:50]}"
        root, entries = matches[0]
        print(f"SNCB archive GTFS root: {root}; files: {[PurePosixPath(e.filename).name for e in entries]}", flush=True)
        seen = set()
        for entry in entries:
            name = PurePosixPath(entry.filename).name
            assert name not in seen, f"duplicate GTFS file: {name}"
            seen.add(name)
            with z.open(entry) as src, (fixture_dir / name).open("wb") as dst:
                shutil.copyfileobj(src, dst)

    metadata = {"url": url, "original_sha256": digest(source), "archive_root": str(root)}
    if not has_shapes(fixture_dir):
        # Generate geometry once, before either variant is imported.
        # The same OSM and generated GTFS are therefore used by both.
        osm_url = "https://github.com/catenarytransit/osm-filter/releases/download/latest/railonly-europe-latest.osm.pbf"
        osm = WORK / "railonly-europe-latest.osm.pbf"
        download(osm_url, osm)
        revision = "93a090a28e1868fc3409bcaed3b9a33a1bebf4af"
        checkout = WORK / "pfaedle"
        if not checkout.exists():
            subprocess.run(["git", "clone", "https://github.com/ad-freiburg/pfaedle.git", str(checkout)], check=True)
        subprocess.run(["git", "-C", str(checkout), "checkout", "--detach", revision], check=True)
        subprocess.run(["git", "-C", str(checkout), "submodule", "update", "--init", "--recursive"], check=True)
        subprocess.run(["cmake", "-S", str(checkout), "-B", str(checkout / "build"), "-DCMAKE_BUILD_TYPE=Release"], check=True)
        subprocess.run(["cmake", "--build", str(checkout / "build"), "--parallel", "2"], check=True)
        subprocess.run(["sudo", "cmake", "--install", str(checkout / "build")], check=True)
        subprocess.run(["pfaedle", "-x", str(osm.resolve()), str(fixture_dir.resolve()),
                        "-F", "--inplace", "--write-colors", "-D", "-m", "rail"], check=True)
        metadata.update({"pfaedle_revision": revision, "osm_url": osm_url, "osm_sha256": digest(osm)})
        assert has_shapes(fixture_dir), "pfaedle did not produce referenced GTFS shapes"
    else:
        print("SNCB archive already contains referenced shapes; reusing them.", flush=True)
        metadata["pfaedle_revision"] = None
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=3) as z:
        for path in sorted(fixture_dir.iterdir()):
            if path.is_file() and path.suffix == ".txt":
                z.write(path, path.name)
    metadata["sha256"] = digest(archive)
    (OUT / "input.json").write_text(json.dumps(metadata, indent=2))
    feed["urls"]["static_current"] = "http://127.0.0.1:8765/sncb.zip"
    # Maple requires a full Atlas (>200 feeds and >100 operators) before
    # ingestion. Preserve the checked-out registry, including SNCB's realtime
    # and operator associations; ONLY_FEED_ID restricts actual downloads.
    assert os.environ.get("ONLY_FEED_ID") == "f-sncb", "benchmark requires SNCB-only ingestion"
    assert os.environ.get("ONLY_FEED_IDS", "f-sncb").strip() == "f-sncb"
    manifest.write_text(json.dumps(doc))
    metadata["atlas_revision"] = subprocess.check_output(
        ["git", "-C", "transitland-atlas", "rev-parse", "HEAD"], text=True
    ).strip()
    (OUT / "input.json").write_text(json.dumps(metadata, indent=2))
    print("Using complete Atlas registry with only f-sncb scheduled for download.", flush=True)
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
    # Report stored corridors separately from repeated tile features.
    corridor_rows = {}
    for variant in ("baseline", "candidate"):
        with (OUT / f"{variant}-corridors.csv").open(newline="") as f:
            data = list(csv.DictReader(f))
        corridor_rows[variant] = {
            "All active corridor rows": sum(int(r["segments"]) for r in data),
            "Visible corridors (use_for_map)": sum(int(r["segments"]) for r in data if r["use_for_map"] == "t"),
            "Hidden corridors": sum(int(r["segments"]) for r in data if r["use_for_map"] == "f"),
            "Visible geometry vertices": sum(int(r["vertices"]) for r in data if r["use_for_map"] == "t"),
            "Visible geometry length (m)": sum(float(r["length_m"]) for r in data if r["use_for_map"] == "t"),
        }
        for scope in sorted({r["scope"] for r in data}):
            for visible in ("t", "f"):
                key = f"{scope} ({'visible' if visible == 't' else 'hidden'})"
                corridor_rows[variant][key] = sum(int(r["segments"]) for r in data if r["scope"] == scope and r["use_for_map"] == visible)
        assert corridor_rows[variant]["Visible corridors (use_for_map)"] > 0
    lines += ["", "## Stored corridors", "", "| Metric | Baseline | Candidate | Change |", "|---|---:|---:|---:|"]
    for key in dict.fromkeys([*corridor_rows["baseline"], *corridor_rows["candidate"]]):
        old = corridor_rows["baseline"].get(key, 0)
        new = corridor_rows["candidate"].get(key, 0)
        delta = f"{(new / old - 1):+.2%}" if old else ("0%" if not new else "n/a")
        lines.append(f"| {key} | {old:,.0f} | {new:,.0f} | {delta} |")
    # The final graph pass can reject an entire large connected component.
    # Surface that failure rather than reporting a no-op as an optimization.
    import re
    diagnostics = {}
    for variant in ("baseline", "candidate"):
        log = (OUT / f"{variant}-maple.log").read_text()
        graph = re.findall(r"Rail graph: paths=(\d+) partitions=\d+ station_candidates=\d+ comparisons=(\d+) overlaps=(\d+) elapsed=([\d.]+)s", log)
        cuts = re.findall(r"Rail graph cuts: components=(\d+) work=(\d+) cuts=(\d+) fallback_paths=(\d+) overlaps=(\d+) elapsed=([\d.]+)s", log)
        assert graph and cuts, f"{variant}: missing rail graph diagnostics"
        paths, comparisons, detected, seconds = graph[-1]
        components, work, cut_count, fallback, retained, cut_seconds = cuts[-1]
        supplemental = re.findall(r"Rail graph supplemental parallel overlaps=(\d+)", log)
        diagnostics[variant] = {
            "Final graph input paths": int(paths),
            "Final graph candidate comparisons": int(comparisons),
            "Detected overlaps": int(detected),
            "Supplemental overlaps": int(supplemental[-1]) if supplemental else 0,
            "Paths discarded by fallback": int(fallback),
            "Overlaps surviving cut propagation": int(retained),
            "Final graph overlap discovery (s)": float(seconds),
            "Final graph cut propagation (s)": float(cut_seconds),
        }
    lines += ["", "## Final operator graph diagnostics", "", "| Metric | Baseline | Candidate |", "|---|---:|---:|"]
    for key, old in diagnostics["baseline"].items():
        new = diagnostics["candidate"][key]
        lines.append(f"| {key} | {old:,} | {new:,} |")
    if corridor_rows["candidate"]["Visible corridors (use_for_map)"] >= corridor_rows["baseline"]["Visible corridors (use_for_map)"]:
        lines += ["", "**No visible corridor count reduction.** Inspect fallback counts before treating latency changes as a successful optimization."]
    lines += ["", "Route coverage: see baseline/candidate-routes.txt. Full ingestion resource usage and fallback events remain in the Maple logs."]
    text = "\n".join(lines)+"\n"
    (OUT/"summary.md").write_text(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text)
    print(text)

if __name__ == "__main__":
    {"prepare": prepare, "report": report}[sys.argv[1]]()
