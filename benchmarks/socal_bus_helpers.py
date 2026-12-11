#!/usr/bin/env python3
"""Offline SoCal benchmark helpers adapted from the existing dominance workflow."""
import hashlib
import json
import math
import os
from pathlib import Path
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path.cwd()
OUT = ROOT / "benchmark-results"
BASE_URL = os.environ.get("DATABASE_URL", "")
BIN = ROOT / "target/release"
WORK = ROOT / "temp" / "socal-osm"
OSR_DATA = ROOT / "temp" / "osr-data"
OSR_ID = "north-america/us/california/socal"
OSR = OSR_DATA / "regions" / OSR_ID
sys.path.insert(0, str(ROOT / "src/routing_regions"))

def run(cmd, log, env=None, timeout=None):
    # Keep full logs as artifacts, but also show long native stages live.
    # Wait with a timeout independently of the output reader, including
    # when the child is silent. Merge stderr to preserve message order.
    args = [str(x) for x in cmd]
    live = log.endswith("-gentian.log")
    print(f"Starting {log}: {' '.join(args)}", flush=True)
    started = time.monotonic()
    with (OUT / log).open("w") as f:
        if not live:
            p = subprocess.run(args, stdout=f, stderr=subprocess.STDOUT,
                               env=env, timeout=timeout, check=False)
        else:
            with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  env=env, text=True, errors="replace", bufsize=1) as p:
                def pump():
                    for line in p.stdout:
                        f.write(line)
                        f.flush()
                        print(f"[{log}] {line.rstrip()}", flush=True)

                reader = threading.Thread(target=pump, daemon=True)
                reader.start()
                try:
                    while True:
                        remaining = None if timeout is None else timeout - (time.monotonic() - started)
                        if remaining is not None and remaining <= 0:
                            raise subprocess.TimeoutExpired(args, timeout)
                        try:
                            p.wait(timeout=30 if remaining is None else min(30, remaining))
                            break
                        except subprocess.TimeoutExpired:
                            print(f"[{log}] still running after {time.monotonic()-started:.0f}s", flush=True)
                finally:
                    if p.poll() is None:
                        p.kill()
                        p.wait()
                    reader.join()
    print(f"Finished {log} in {time.monotonic()-started:.1f}s (exit {p.returncode})", flush=True)
    if p.returncode:
        print((OUT / log).read_text(errors="replace")[-12000:], file=sys.stderr)
        raise RuntimeError(f"{cmd[0]} failed: {p.returncode}; see {log}")

def sql(url, statement):
    return subprocess.check_output(["psql", url, "-X", "-v", "ON_ERROR_STOP=1",
                                    "-Atc", statement], text=True).strip()

def dump(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")

def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def haversine_km(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))

class BenchmarkWorker:
    """One persistent, sequential JSONL process per A/B variant."""

    def __init__(self, mode):
        self.mode = mode
        self.log_path = OUT / f"{mode}-worker.log"
        self.records = queue.Queue()
        self.process = None
        self.log = None
        self.reader = None

    def _read_stdout(self):
        try:
            for line in self.process.stdout:
                self.records.put(line)
        finally:
            self.records.put(None)

    def _receive(self, timeout):
        try:
            line = self.records.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError(f"{self.mode} worker timed out; see {self.log_path}") from exc
        if line is None:
            raise RuntimeError(f"{self.mode} worker exited; see {self.log_path}")
        try:
            return json.loads(line)
        except ValueError as exc:
            raise RuntimeError(f"Invalid JSONL from {self.mode}: {line[:200]!r}") from exc

    def close(self):
        if self.process is not None:
            try:
                if self.process.stdin is not None:
                    try:
                        self.process.stdin.close()
                    except BrokenPipeError:
                        pass
                try:
                    self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait()
                if self.reader is not None:
                    self.reader.join(timeout=5)
                if self.process.stdout is not None:
                    self.process.stdout.close()
            finally:
                self.process = None
        if self.log is not None:
            self.log.close()
            self.log = None

    def __exit__(self, exc_type, exc, tb):
        self.close()

def percentile(xs, p):
    return sorted(xs)[max(0, math.ceil(len(xs) * p) - 1)]

def build_local_osr(cfg, stem="switzerland"):
    """Extract the prepared PBF once, with no further requests to OSM providers."""
    inputs = json.loads((OUT / "inputs.json").read_text())
    geometry = json.loads((WORK / f"{stem}.geojson").read_text())
    if geometry.get("type") != "MultiPolygon":
        raise ValueError("expected converted MultiPolygon boundary")
    OSR.parent.mkdir(parents=True, exist_ok=True)
    # The extractor creates its output directory itself. Use a sibling
    # temporary parent so a failed extraction does not overwrite an existing graph.
    with tempfile.TemporaryDirectory(prefix=f"{stem}-osr-", dir=OSR.parent) as tmp:
        staging = Path(tmp) / "graph"
        cmd = [ROOT / "osr-extract", "--with_platforms=true",
               "-i", WORK / f"{stem}.checked.osm.pbf", "-o", staging]
        try:
            run(cmd, "osr-extract.log", timeout=7200)
        except RuntimeError:
            # Preserve the original failure and collect a native stack trace
            # if the checked input still triggers a bug in the pinned OSR.
            if shutil.which("gdb"):
                try:
                    run(["gdb", "--batch", "-ex", "set pagination off",
                         "-ex", "run", "-ex", "thread apply all bt 12",
                         "--args", *cmd], "osr-extract-backtrace.log", timeout=1200)
                except (RuntimeError, subprocess.TimeoutExpired):
                    pass
            raise
        for name in ("routing.bin", "node_to_osm.bin", "way_osm_idx.bin"):
            if (staging / name).stat().st_size <= 0:
                raise ValueError(f"incomplete OSR graph: {name}")
        for name in ("node_pos.bin", "node_is_platform.bin", "way_is_platform.bin",
                     "platform_ref_data.bin", "platform_ref_index.bin",
                     "platform_names_idx_0.bin", "platform_names_idx_1.bin",
                     "platform_names_data.bin"):
            if not (staging / name).is_file():
                raise ValueError(f"missing OSR platform index: {name}")
        dump(staging / "boundary.geojson", geometry)
        revision = "sha256:" + inputs["checked_pbf_sha256"]
        dump(staging / "manifest.json", {
            "id": OSR_ID, "pbf_url": inputs["pbf_url"],
            "revision": revision, "boundary_url": inputs["boundary_url"],
            "generated_unix_seconds": int(time.time()),
            "extractor": str(ROOT / "osr-extract"),
            "with_platforms": True,
        })
        if OSR.exists():
            # Only replace our isolated benchmark graph, never the normal OSR data dir.
            shutil.rmtree(OSR)
        staging.rename(OSR)
    points = [p for polygon in geometry["coordinates"] for ring in polygon for p in ring]
    bbox = [min(p[0] for p in points), min(p[1] for p in points),
            max(p[0] for p in points), max(p[1] for p in points)]
    dump(OSR_DATA / "regions.geojson", {
        "type": "FeatureCollection",
        "features": [{
            "type": "Feature", "bbox": bbox, "geometry": geometry,
            "properties": {"id": OSR_ID, "directory": "regions/" + OSR_ID,
                           "pbf_url": inputs["pbf_url"], "revision": revision,
                           "boundary_url": inputs["boundary_url"]},
        }],
    })
    # Use the existing offline validator/fingerprint command to publish the
    # same identity as normal osm_manager run. It does not contact Geofabrik.
    run([ROOT / "src/osm_manager/target/release/osm_manager", "--config", cfg, "fingerprint"],
        "osr-fingerprint.log", timeout=7200)
    graph_files = {p.name: p.stat().st_size for p in OSR.iterdir() if p.is_file()}
    dump(OUT / "osr-sizes.json", graph_files)


