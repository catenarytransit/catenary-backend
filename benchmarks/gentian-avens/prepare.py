#!/usr/bin/env python3
"""Prepare one immutable OSR/shared-Aster snapshot and real OSM stop coordinates.

The timed experiment excludes this preprocessing. The source stop corpus is
OSM-derived; it is not a claim to compile a complete GTFS timetable.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import time
import xml.etree.ElementTree as ET

PLATFORM_FILES = (
    "node_pos.bin", "node_is_platform.bin", "way_is_platform.bin",
    "platform_ref_data.bin", "platform_ref_index.bin", "platform_names_idx_0.bin",
    "platform_names_idx_1.bin", "platform_names_data.bin",
)


def extraction_command(extractor: Path, source: Path, output: Path) -> list[str | Path]:
    # OSR's bool option requires an explicit value. Its default is false.
    return [extractor, "--with_platforms=true", "-i", source, "-o", output]


def verify_platform_files(directory: Path) -> None:
    missing = [name for name in PLATFORM_FILES if not (directory / name).is_file()]
    if missing:
        raise ValueError(f"native extraction omitted platform matching files: {missing}")
    # Some legitimate platform indexes are empty; existence is the invariant,
    # matching OSM Manager's validation of this pinned OSR revision.


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def extract_stops(xml: Path, max_stops: int) -> tuple[list[dict], int]:
    stops = []
    for event, element in ET.iterparse(xml, events=("end",)):
        if element.tag != "node":
            continue
        tags = {tag.attrib["k"]: tag.attrib["v"] for tag in element.findall("tag")}
        selected = (tags.get("public_transport") in {"platform", "stop_position"}
                    or tags.get("highway") == "bus_stop"
                    or tags.get("railway") in {"station", "halt"})
        if selected:
            lat, lon = float(element.attrib["lat"]), float(element.attrib["lon"])
            if not (math.isfinite(lat) and math.isfinite(lon) and -90 <= lat <= 90 and -180 <= lon <= 180):
                raise ValueError("OSM stop coordinate is invalid")
            osm_id = int(element.attrib["id"])
            stops.append({"id": f"osm-node/{osm_id}", "osm_node_id": osm_id,
                          "name": tags.get("name", ""), "lat": lat, "lon": lon,
                          "platform_code": tags.get("local_ref", tags.get("ref", "")),
                          "route_names": [x.strip() for x in tags.get("route_ref", "").split(";") if x.strip()]})
        element.clear()
    stops.sort(key=lambda stop: stop["osm_node_id"])
    if len({stop["osm_node_id"] for stop in stops}) != len(stops):
        raise ValueError("duplicate OSM node IDs in source stop corpus")
    total = len(stops)
    if max_stops and total > max_stops:
        # Uniformly subsample sorted IDs without random seeds or synthetic copies.
        stops = [stops[(i * total) // max_stops] for i in range(max_stops)]
    if len(stops) < 2:
        raise ValueError("source contains fewer than two transit-stop nodes")
    return stops, total


def file_record(path: Path, root: Path) -> dict:
    if path.is_symlink():
        raise ValueError(f"snapshot may not contain symlinks: {path}")
    return {"path": path.relative_to(root).as_posix(), "bytes": path.stat().st_size, "sha256": sha256(path)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-pbf", type=Path, required=True)
    parser.add_argument("--native-dir", type=Path, required=True)
    parser.add_argument("--aster-bin", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--max-stops", type=int, default=10_000, help="0 keeps all real stop nodes")
    parser.add_argument("--leaf-size", type=int, default=4096)
    parser.add_argument("--source-url", default="local input")
    args = parser.parse_args()
    if args.max_stops < 0 or args.leaf_size < 1:
        parser.error("invalid stop count or leaf size")
    source, native, aster, output = (p.resolve() for p in
                                     [args.source_pbf, args.native_dir, args.aster_bin, args.output_dir])
    for binary in [aster, *(native / name for name in ["osr-extract", "aster-osr-export", "aster-ifc-order"])]:
        if not binary.is_file() or not os.access(binary, os.X_OK):
            parser.error(f"required executable is unavailable: {binary}")
    if output.exists() and any(output.iterdir()):
        parser.error("preparation output directory must be empty")
    output.mkdir(parents=True, exist_ok=True)
    stages = {}

    def run(stage: str, command: list[str | Path]) -> str:
        print(f"Preparing {stage}", flush=True)
        start = time.monotonic()
        result = subprocess.run([str(x) for x in command], text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        (output / f"{stage}.log").write_text(result.stdout)
        stages[stage] = {"seconds": time.monotonic() - start, "exit_code": result.returncode}
        (output / "stages.json").write_text(json.dumps(stages, indent=2) + "\n")
        if result.returncode:
            raise RuntimeError(f"preparation failed: {stage}; see {output / (stage + '.log')}")
        return result.stdout

    pbf_sha = sha256(source)
    run("stop-filter", ["osmium", "tags-filter", source,
                        "n/public_transport=platform,stop_position", "n/highway=bus_stop",
                        "n/railway=station,halt", "-o", output / "stops.osm.pbf"])
    run("stop-xml", ["osmium", "cat", output / "stops.osm.pbf", "-f", "osm", "-o", output / "stops.osm"])
    stops, available = extract_stops(output / "stops.osm", args.max_stops)
    (output / "stops.json").write_text(json.dumps({
        "schema_version": 1, "source": "real OSM transit-stop nodes; no GTFS schedules",
        "source_pbf_sha256": pbf_sha, "available_stops": available,
        "selection": {"max_stops": args.max_stops, "method": "evenly spaced sorted OSM node IDs"},
        "stops": stops,
    }, indent=2) + "\n")
    osr = output / "osr"
    run("extract", extraction_command(native / "osr-extract", source, osr))
    verify_platform_files(osr)
    run("cycling-policy", [native / "aster-osr-export", "--osr-dir", osr,
                           "--source-osm", source, "--write-cycling-policy", osr / "aster-cycling-policy.bin"])
    for profile in ("foot", "bike"):
        export = output / f"{profile}-export"
        run(f"export-{profile}", [native / "aster-osr-export", "--osr-dir", osr,
                                 "--profile", profile, "--output", export])
        metadata_path = export / "metadata.json"
        metadata = json.loads(metadata_path.read_text())
        metadata.update(source_pbf_sha256=pbf_sha, graph_scope="gentian-memory-regional-experiment")
        metadata_path.write_text(json.dumps(metadata, indent=2) + "\n")
    order = output / "order"
    run("shared-ifc", [native / "aster-ifc-order", "--profile-input", f"foot={output / 'foot-export'}",
                       "--profile-input", f"bike={output / 'bike-export'}", "--output", order,
                       "--leaf-size", str(args.leaf_size), "--threads", "1"])
    for profile in ("foot", "bike"):
        run(f"import-{profile}", [aster, "import", "--input", output / f"{profile}-export",
                                  "--output", output / f"{profile}.aster",
                                  "--order", order / profile / "order.u32",
                                  "--partitions", order / profile / "partitions.u32"])
    routing = output / "region.aster"
    run("pack-shared", [aster, "pack", "--foot", output / "foot.aster",
                        "--bike", output / "bike.aster", "--output", routing])
    info = json.loads(run("routing-info", [aster, "info", "--graph", routing]))
    native_files = [file_record(path, osr) for path in sorted(osr.rglob("*")) if path.is_file()]
    if not native_files or not sum(record["bytes"] for record in native_files):
        raise ValueError("empty native snapshot")
    manifest = {"schema_version": 1, "source_pbf_sha256": pbf_sha,
                "platforms_enabled": True,
                "source_url": args.source_url, "source_pbf_bytes": source.stat().st_size,
                "routing": file_record(routing, output), "native_files": native_files,
                "stops": file_record(output / "stops.json", output),
                "stop_count": len(stops), "available_stops": available,
                "storage": info.get("storage"), "stages": stages, "complete": True}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps({"complete": True, "stops": len(stops), "routing_bytes": routing.stat().st_size}))


if __name__ == "__main__":
    main()
