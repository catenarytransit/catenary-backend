#!/usr/bin/env python3
"""Tisseo production-vs-directional pruning benchmark, on identical inputs."""
import argparse
import json
import os
import re
import subprocess
import unicodedata
from pathlib import Path

import osmium
from check_swiss_osm import check
import socal_bus_helpers as bench
import prepare_socal_test as fixture
from prepare_socal_bus_osm import wget

OUT = Path("benchmark-results")
WORK = Path("temp/toulouse")
FEED = "f-spc0-tisséo"
PBF_URL = "https://download.openstreetmap.fr/extracts/europe/france/midi_pyrenees/haute_garonne.osm.pbf"
LOCAL_NAMES = ("Pouvourville", "Eglise Pouvourville", "Église Pouvourville", "Pastel", "Estérel", "Esterel")


def prepare():
    OUT.mkdir(exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    atlas = Path("transitland-atlas")
    manifest = json.loads((atlas / "feeds/data.toulouse-metropole.fr.dmfr.json").read_text())
    feed = next(f for f in manifest["feeds"] if f["id"] == FEED)
    assert feed["spec"] == "gtfs" and feed["urls"]["static_current"]
    pbf = WORK / "haute_garonne.osm.pbf"
    checked = WORK / "haute_garonne.checked.osm.pbf"
    wget(PBF_URL, pbf)
    check(pbf, checked, OUT / "osm-validation.json")
    box = osmium.FileProcessor(str(pbf)).header.box()
    if box.valid():
        west, south = box.bottom_left.lon, box.bottom_left.lat
        east, north = box.top_right.lon, box.top_right.lat
    else:
        west, south, east, north = 180.0, 90.0, -180.0, -90.0
        for obj in osmium.FileProcessor(str(pbf)):
            if not obj.is_node():
                break
            if obj.location.valid():
                lon, lat = obj.location.lon, obj.location.lat
                west, south = min(west, lon), min(south, lat)
                east, north = max(east, lon), max(north, lat)
    assert west < 1.45 < east and south < 43.57 < north, "OSM extract does not cover Toulouse"
    boundary = Path("routing_regions/haute_garonne.geojson")
    boundary.parent.mkdir(exist_ok=True)
    bench.dump(boundary, {"type": "MultiPolygon", "coordinates": [
        [[[west,south],[east,south],[east,north],[west,north],[west,south]]]
    ]})
    fixture.FEEDS = (FEED,)
    config = Path("routing_regions.toml")
    fixture.prepare(boundary, config, os.environ["DATABASE_URL"], "./transitland-atlas")
    config.write_text(config.read_text().replace("southern-california", "toulouse")
                      .replace("Southern California integration test", "Toulouse Tisseo"))
    bench.dump(OUT / "inputs.json", {
        "feed_id": FEED, "feed_url": feed["urls"]["static_current"],
        "atlas_revision": subprocess.check_output(["git","-C",str(atlas),"rev-parse","HEAD"],text=True).strip(),
        "osm_url": PBF_URL, "pbf_sha256": bench.digest(pbf),
        "checked_pbf_sha256": bench.digest(checked),
        "bbox": [west,south,east,north], "bus_transfer_meters": 650,
    })
    # Gentian can fingerprint the local graph directly; no osm_manager build,
    # network fetch, or second OSR graph is needed.
    bench.run([Path.cwd() / "osr-extract", "--with_platforms=true", "-i", checked,
               "-o", WORK / "osr"], "osr-extract.log", timeout=7200)
    assert (WORK / "osr/routing.bin").stat().st_size > 0


def norm(name):
    return "".join(c for c in unicodedata.normalize("NFKD", name or "").casefold()
                   if c.isalnum())


def read_variant(variant):
    log = (OUT / f"{variant}-gentian.log").read_text()
    inspect = json.loads((OUT / f"{variant}-stops.json").read_text())
    match = re.findall(r"Wrote (\d+) bytes; (\d+) stops, (\d+) RAPTOR routes, (\d+) trips, (\d+) footpaths", log)
    assert match, f"{variant}: no timetable publication"
    data = dict(zip(("bytes","stops","routes","trips","footpaths"),map(int,match[-1])))
    counts = re.findall(r"before=(\d+) after=(\d+) source_witness=(\d+) nearer_witness=(\d+) elapsed_ms=(\d+)", log)
    assert counts, f"{variant}: pruning did not run"
    data["pruning"] = dict(zip(("before","after","source_witness","nearer_witness","elapsed_ms"),map(int,counts[-1])))
    assert data["pruning"]["after"] == data["footpaths"]
    assert data["pruning"]["before"] - data["footpaths"] == data["pruning"]["source_witness"] + data["pruning"]["nearer_witness"]
    assert data["trips"] > 0 and data["routes"] > 0
    assert {s["feed_id"] for s in inspect["sources"]} == {FEED}, inspect["sources"]
    data["sources"] = sorted(inspect["sources"], key=lambda x: json.dumps(x, sort_keys=True))
    for key, pat in {
        "peak_rss_kib": r"Maximum resident set size \(kbytes\): (\d+)",
        "user_cpu_seconds": r"User time \(seconds\): ([\d.]+)",
        "system_cpu_seconds": r"System time \(seconds\): ([\d.]+)",
        "wall_seconds": r"BENCH_WALL_SECONDS=([\d.]+)",
    }.items():
        m = re.search(pat, log)
        assert m, (variant,key)
        data[key] = float(m.group(1))
    data["files"] = {p.name: p.stat().st_size for p in (Path("compiled") / variant).glob("toulouse.*")}
    data["total_published_bytes"] = sum(data["files"].values())
    # Compare real GTFS identity rather than volatile internal LocationIdx.
    targeted = {"eglise pouvourville","estérel","pastel"}
    targeted = {norm(n) for n in targeted}
    edges = {}
    for row in inspect.get("footpaths", []):
        if norm(row["stop"]["name"]) != "pouvourville":
            continue
        for direction in ("outgoing", "incoming"):
            for edge in row[direction]:
                if norm(edge["stop"]["name"]) in targeted:
                    key = (row["stop"]["source"], row["stop"]["id"], direction,
                           edge["stop"]["source"], edge["stop"]["id"])
                    edges[key] = {"from":row["stop"],"direction":direction,**edge}
    data["pouvourville_target_edges"] = list(edges.values())
    data["pouvourville_count"] = len(edges)
    return data


def report():
    prod, new = (read_variant(v) for v in ("production","directional"))
    for k in ("stops","routes","trips","sources"):
        assert prod[k] == new[k], f"different schedule input: {k}"
    assert prod["pruning"]["before"] == new["pruning"]["before"], "different capped closure input"
    assert prod["footpaths"] > 0
    ratio = 1 - new["footpaths"] / prod["footpaths"]
    local_before, local_after = prod["pouvourville_count"], new["pouvourville_count"]
    local_ratio = 1 - local_after / local_before if local_before else None
    min_ratio = float(os.environ.get("MIN_GLOBAL_REDUCTION", "0.15"))
    min_local = float(os.environ.get("MIN_LOCAL_REDUCTION", "0.50"))
    assert 0 < min_ratio < 1 and 0 < min_local <= 1
    summary = {"production":prod,"directional":new,"global_reduction":ratio,
               "local_reduction":local_ratio,"required_global_reduction":min_ratio,
               "required_local_reduction":min_local}
    bench.dump(OUT / "comparison.json", summary)
    lines = ["## Toulouse Tisséo: production vs directional pruning",
             "Both variants use the same imported feed, OSM extract, service horizon, and **650 m bus cutoff**.",
             "", "| Metric | Production | Directional |", "|---|---:|---:|"]
    for k in ("footpaths","pouvourville_count","bytes","total_published_bytes",
              "peak_rss_kib","wall_seconds","user_cpu_seconds","system_cpu_seconds"):
        lines.append(f"| {k} | {prod[k]:,.2f} | {new[k]:,.2f} |")
    lines += ["", f"Global additional reduction: **{ratio:.2%}** (required {min_ratio:.0%}).",
              f"Pouvourville ↔ Église/Pastel/Estérel: **{local_before} → {local_after}** directed links."]
    if local_ratio is not None:
        lines.append(f"Local reduction: **{local_ratio:.2%}** (required {min_local:.0%}).")
    else:
        lines.append("Production contained no matching screenshot links; fixture could not reproduce the case.")
    message = "\n".join(lines) + "\n"
    print(message)
    (OUT / "summary.md").write_text(message)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as file:
            file.write(message)
    assert ratio >= min_ratio, "global footpath reduction below target"
    assert local_before > 0 and local_ratio >= min_local, "Pouvourville regression target not met"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("prepare","report"))
    args = parser.parse_args()
    {"prepare":prepare,"report":report}[args.phase]()
