#!/usr/bin/env python3
"""Download one SoCal extract using wget, then publish the OSR graph offline."""
import os
from pathlib import Path
import subprocess

import osmium
import socal_bus_helpers as bench
from check_swiss_osm import check
from prepare_socal_test import prepare

ROOT = Path.cwd()
OUT = ROOT / "benchmark-results"
WORK = ROOT / "temp" / "socal-osm"
ID = "north-america/us/california/socal"
PBF_URL = os.environ.get("SOCAL_PBF_URL", "https://geo2day.com/north_america/us/california/socal.pbf")
FIXED_ENDPOINTS = [
    (33.6461, -117.8427), (34.0537, -118.2428),
    (34.0931745, -118.1312313), (34.01023, -118.49635),
    (34.078, -118.124), (34.094, -118.137),
]

def wget(url, path):
    partial = path.with_name(path.name + ".part")
    partial.unlink(missing_ok=True)
    cmd = ["wget", "--tries=4", "--retry-connrefused", "--waitretry=15",
           "--connect-timeout=30", "--read-timeout=120", "--progress=dot:giga",
           "--output-document", str(partial)]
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
    wget(PBF_URL, pbf)

    checked = WORK / "socal.checked.osm.pbf"
    check(pbf, checked, OUT / "socal-osm-validation.json")
    # Geo2day supplies the PBF, not a Geofabrik-style polygon. Prefer the
    # declared bounds and fall back to node extent for headerless extracts.
    # Either is a bounding rectangle, not an exact clipping polygon.
    geojson = WORK / "socal.geojson"
    box = osmium.FileProcessor(str(pbf)).header.box()
    boundary_kind = "pbf-header-bbox"
    if box.valid():
        west, south = box.bottom_left.lon, box.bottom_left.lat
        east, north = box.top_right.lon, box.top_right.lat
    else:
        print("PBF has no valid header bbox; calculating node extent", flush=True)
        boundary_kind = "pbf-node-bbox"
        west, south, east, north = 180.0, 90.0, -180.0, -90.0
        for obj in osmium.FileProcessor(str(pbf)):
            if not obj.is_node():
                break  # The validator above enforces nodes before ways.
            if obj.location.valid():
                lon, lat = obj.location.lon, obj.location.lat
                west, south = min(west, lon), min(south, lat)
                east, north = max(east, lon), max(north, lat)
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        raise ValueError("invalid SoCal PBF bounds")
    if not all(west <= lon <= east and south <= lat <= north
               for lat, lon in FIXED_ENDPOINTS):
        raise ValueError("PBF bounds do not cover all fixed SoCal endpoints")
    bench.dump(geojson, {"type": "MultiPolygon", "coordinates": [
        [[[west, south], [east, south], [east, north], [west, north], [west, south]]]
    ]})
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
        "pbf_url": PBF_URL, "boundary_url": PBF_URL, "boundary_kind": boundary_kind,
        "boundary_bbox": [west, south, east, north],
        "pbf_sha256": bench.digest(pbf), "checked_pbf_sha256": bench.digest(checked),
        "boundary_geojson_sha256": bench.digest(geojson),
        "pbf_tls_verification": True,
    })
    bench.build_local_osr(cfg, stem="socal")

if __name__ == "__main__":
    main()
