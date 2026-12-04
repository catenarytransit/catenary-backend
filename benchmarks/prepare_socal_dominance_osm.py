#!/usr/bin/env python3
"""Download one SoCal extract using wget, then publish the OSR graph offline."""
import json
import os
from pathlib import Path
import subprocess
import sys

import osmium
import swiss_dominance as bench
from check_swiss_osm import check
from prepare_socal_test import geojson_from_poly, prepare

ROOT = Path.cwd()
OUT = ROOT / "benchmark-results"
WORK = ROOT / "temp" / "socal-osm"
ID = "north-america/us/california/socal"
URLS = [
    "https://download.geofabrik.de/north-america/us/california/socal/socal-latest.osm.pbf",
    "https://download.geofabrik.de/north-america/us/california/socal-latest.osm.pbf",
]

def wget(url, path, insecure=False):
    partial = path.with_name(path.name + ".part")
    partial.unlink(missing_ok=True)
    cmd = ["wget", "--tries=4", "--retry-connrefused", "--waitretry=15",
           "--connect-timeout=30", "--read-timeout=120", "--progress=dot:giga",
           "--output-document", str(partial)]
    if insecure:
        # Explicit benchmark-only exception for the public OSM PBF.
        cmd.append("--no-check-certificate")
    try:
        subprocess.run([*cmd, url], check=True, timeout=3600)
        if partial.stat().st_size == 0:
            raise ValueError("empty download")
        partial.replace(path)
    finally:
        partial.unlink(missing_ok=True)

def main():
    WORK.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(parents=True, exist_ok=True)
    pbf = WORK / "socal.osm.pbf"
    for url in URLS:
        try:
            wget(url, pbf, insecure=True)
            break
        except (subprocess.SubprocessError, OSError, ValueError) as err:
            print(f"OSM download failed: {url}: {err}", flush=True)
    else:
        raise RuntimeError("all SoCal PBF URLs failed")

    # Prefer the matching polygon with normal TLS verification. If the
    # provider will only serve the PBF, use its declared extract bounds,
    # not the entire California polygon. Record the less precise boundary.
    poly = WORK / "socal.poly"
    geojson = WORK / "socal.geojson"
    boundary_url = url.replace("-latest.osm.pbf", ".poly")
    boundary_kind = "geofabrik-poly"
    try:
        wget(boundary_url, poly)
        geojson_from_poly(poly, geojson)
    except (subprocess.SubprocessError, OSError, ValueError) as err:
        print(f"Polygon unavailable: {err}; using PBF header bounds", flush=True)
        box = osmium.FileProcessor(str(pbf)).header.box()
        west, south = box.bottom_left.lon, box.bottom_left.lat
        east, north = box.top_right.lon, box.top_right.lat
        if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
            raise ValueError("invalid PBF header bounds")
        if not (west <= -118.49635 <= east and south <= 33.6461 <= north
                and west <= -117.8427 <= east and south <= 34.0931745 <= north):
            raise ValueError("PBF header does not cover fixed SoCal endpoints")
        bench.dump(geojson, {"type":"MultiPolygon","coordinates":[[[[west,south],[east,south],[east,north],[west,north],[west,south]]]]})
        boundary_kind = "pbf-header-bbox"
        boundary_url = url

    checked = WORK / "socal.checked.osm.pbf"
    check(pbf, checked, OUT / "socal-osm-validation.json")
    boundary = ROOT / "routing_regions/california.geojson"
    boundary.parent.mkdir(parents=True, exist_ok=True)
    boundary.write_bytes(geojson.read_bytes())
    prepare(boundary, ROOT / "routing_regions.toml", os.environ["DATABASE_URL"], "./transitland-atlas")
    cfg = ROOT / "catenaryconfig.toml"
    cfg.write_text(cfg.read_text().replace('regions = ["north-america/us/california"]', f'regions = ["{ID}"]'))
    bench.WORK = WORK
    bench.OSR_DATA = ROOT / "temp/osr-data"
    bench.OSR_ID = ID
    bench.OSR = bench.OSR_DATA / "regions" / ID
    bench.dump(OUT / "inputs.json", {
        "pbf_url": url, "boundary_url": boundary_url, "boundary_kind": boundary_kind,
        "pbf_sha256": bench.digest(pbf), "checked_pbf_sha256": bench.digest(checked),
        "boundary_geojson_sha256": bench.digest(geojson),
        "pbf_tls_verification": False,
    })
    bench.build_local_osr(cfg, stem="socal")

if __name__ == "__main__":
    main()
