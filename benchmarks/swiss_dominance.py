#!/usr/bin/env python3
"""Compare the main-equivalent path against same-trip certificates on shared inputs."""
import argparse
import csv
from datetime import date, datetime, timedelta
import hashlib
import json
import math
import os
import random
import queue
from contextlib import ExitStack, contextmanager
from pathlib import Path
import re
import shutil
import tempfile
import statistics
import subprocess
import sys
import time
import threading
from zoneinfo import ZoneInfo
import zipfile
from urllib.parse import urlsplit

ROOT = Path.cwd()
OUT = ROOT / "benchmark-results"
WORK = ROOT / "temp" / "swiss-raptor"
FEED = "f-u0-switzerland"
ATLAS = ROOT / "catenary-atlas"
ATLAS_FEED = Path("feeds/opentransportdata.swiss.dmfr.json")
OSM_SOURCES = {
    "bbbike": (
        "https://data.bbbike.org/osm/region/europe/switzerland/switzerland.json",
        "https://data.bbbike.org/osm/pbf/region/europe/switzerland.osm.pbf",
    ),
    "sosm": (
        "https://planet.nalps.osm.ch/switzerland-padded.poly",
        "https://planet.nalps.osm.ch/switzerland-padded.osm.pbf",
    ),
    "geofabrik": (
        "https://download.geofabrik.de/europe/switzerland.poly",
        "https://download.geofabrik.de/europe/switzerland-latest.osm.pbf",
    ),
}
AUTO_OSM_SOURCES = ("bbbike", "geofabrik")
OSR_DATA = WORK / "osr-data"
OSR_ID = "europe/switzerland"
OSR = OSR_DATA / "regions" / OSR_ID
VARIANTS = ("main", "parametric-legacy", "precomputed-multi", "parametric-filtra", "route-position", "active-columns", "hybrid", "all-precomputed")
SPEEDS = tuple(float(s) for s in os.environ.get("BENCH_SPEEDS", "0.73,0.8,1.19,1.2,1.37,1.8").split(","))
assert SPEEDS and len(set(SPEEDS)) == len(SPEEDS) and all(0.5 <= s <= 2.0 for s in SPEEDS)
COUNTERS = ["footpaths_pruned_by_certificate","footpaths_pruned_by_multiple_witnesses","footpaths_pruned_by_window","footpath_blocks_skipped","footpath_edges_skipped_by_blocks","certificates_invalidated_by_speed","certificates_invalidated_by_realtime","route_prefix_events_skipped","route_suffix_events_skipped","transport_calendar_days_skipped","transport_columns_skipped_by_calendar","ultra_witness_prunes","filtra_witness_prunes","certificate_transport_probes"]
COUNTERS += ["precomputed_single_edges_avoided","precomputed_multi_edges_avoided","filtra_edges_avoided","hybrid_edges_avoided","precomputed_graph_points","filtra_graph_points","filtra_window_fallbacks","precomputed_speed_fallbacks","precomputed_realtime_fallbacks","filtra_mode_fallbacks","route_occurrences_marked","active_column_mask_probes","active_columns_skipped"]
WORK_COUNTERS = ("footpath_edges_examined", "stop_events_scanned", "routes_scanned",
                 "transport_lookup_calls", "transport_lookup_probes", "active_transport_days",
                 "labels_improved", "profile_journeys_rejected", *COUNTERS)

def variants(speed):
    if os.environ.get("BENCH_FILTRA_ONLY") == "1":
        return ("main", "parametric-filtra")
    return VARIANTS + (("legacy",) if speed == 1.2 and os.environ.get("BENCH_LEGACY", "1") == "1" else ())
BASE_URL = os.environ.get("DATABASE_URL", "")
BIN = ROOT / "target/release"

def binaries(mode):
    return BIN

sys.path.insert(0, str(ROOT / "src/routing_regions"))
from prepare_socal_test import geojson_from_poly
from run_timed_query import TIMING_FIELDS

def run(cmd, log, env=None, timeout=None):
    # Keep full logs as artifacts, but also show long native stages live.
    # Wait with a timeout independently of the output reader, including
    # when the child is silent. Merge stderr to preserve message order.
    args = [str(x) for x in cmd]
    live = log.endswith("-gentian.log") or log == "filtra.log"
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

def download(url, target):
    # Curl's default retry policy does not retry every connection failure
    # (including some exit-7 failures). Keep partial data out of the final
    # path and give transient upstream outages time to recover.
    temporary = target.with_name(target.name + ".download")
    temporary.unlink(missing_ok=True)
    try:
        subprocess.run(["curl", "-fL", "--retry", "8",
                        "--retry-all-errors", "--retry-connrefused",
                        "--retry-max-time", "900",
                        "--connect-timeout", "60", "--max-time", "2400",
                        "-o", str(temporary), url], check=True)
        if temporary.stat().st_size == 0:
            raise ValueError(f"empty download: {url}")
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)

def dump(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")

def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def swiss_atlas_entry(atlas):
    path = atlas / ATLAS_FEED
    document = json.loads(path.read_text(encoding="utf-8"))
    feeds = [f for f in document["feeds"] if f["id"] == FEED and f["spec"] == "gtfs"]
    if len(feeds) != 1:
        raise ValueError(f"expected exactly one static {FEED} entry in {path}")
    urls = feeds[0]["urls"]
    url = urls["static_current"]
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError(f"invalid static_current for {FEED}")
    return path, document, urls

def validate_gtfs(path):
    with zipfile.ZipFile(path) as archive:
        required = {"agency.txt", "stops.txt", "routes.txt", "trips.txt", "stop_times.txt"}
        names = set(archive.namelist())
        if not required.issubset(names) or not names.intersection({"calendar.txt", "calendar_dates.txt"}):
            raise ValueError(f"not a complete GTFS archive: {path}")
        bad = archive.testzip()
        if bad is not None:
            raise ValueError(f"corrupt GTFS member: {bad}")

def download_snapshot(atlas, archive):
    path, _, urls = swiss_atlas_entry(atlas)
    source = urls["static_current"]
    print(f"Downloading {FEED} from Catenary Atlas: {source}", flush=True)
    partial = archive.with_name(archive.name + ".part")
    partial.unlink(missing_ok=True)
    try:
        download(source, partial)
        validate_gtfs(partial)
        partial.replace(archive)
    finally:
        partial.unlink(missing_ok=True)
    return {"url": source, "atlas_file": str(path.relative_to(atlas)),
            "gtfs_sha256": digest(archive), "gtfs_bytes": archive.stat().st_size,
            "attribution": "https://opentransportdata.swiss"}

def patch_atlas(local_url):
    # Preserve the real feed metadata and share exactly one snapshot between
    # both Maple imports. Only this isolated checkout is modified.
    path, document, urls = swiss_atlas_entry(ATLAS)
    urls["static_current"] = local_url
    dump(path, document)


def config(url):
    path = ROOT / "catenaryconfig.toml"
    path.write_text(f"""[maple]
transitland = "./catenary-atlas"
use_girolle = false
no_elastic = true
delete_before_ingest = false
threads_gtfs = 2
force_ingest_all = true
bypass_temp_delete = false
gtfs_zip_temp = "./temp/gtfs_zip"
gtfs_uncompressed_temp = "./temp/gtfs_uncompressed"
only_feed_ids = ["{FEED}"]

[postgres]
database_url = "{url}"
max_connections = 16

[osm_manager]
data_dir = "{OSR_DATA}"
temp_dir = "{WORK / 'osr-working'}"
osr_extract = "./osr-extract"
regions = ["europe/switzerland"]
""")
    return path

def region_config(mode):
    target = WORK / mode / "regions.toml"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f"""schema_version = 1
data_dir = "{target.parent}"
[[regions]]
id = "switzerland"
name = "Swiss dominance benchmark"
geojson = ["{WORK / 'switzerland.geojson'}"]
""")
    return target

def database(mode):
    return BASE_URL

def env_for(mode):
    return dict(os.environ, DATABASE_URL=database(mode),
                EDELWEISS_FOOTPATH_DOMINANCE="0",
                BENCH_PRECOMPUTED_SPEEDS=",".join(map(str,SPEEDS)),
                BENCH_REQUIRE_PERSISTED_FILTRA="1",
                BENCH_PREWARM_LEGACY="1" if any("legacy" in variants(s) for s in SPEEDS) else "0",
                GENTIAN_BENCH_PACKED_OFFSETS="0",
                MAPLE_SYRUP_V2_CONFIG=str(WORK / "v2.toml"))

def table_counts(mode):
    url = database(mode)
    result = {}
    for table in ("itinerary_pattern", "maple_v2_structure", "maple_v2_trip_major",
                  "maple_v2_stop_unified", "trips_compressed", "stops"):
        result[table] = int(sql(url, f"SELECT count(*) FROM gtfs.{table} WHERE onestop_feed_id = '{FEED}'"))
    result["database_bytes"] = int(sql(url, "SELECT pg_database_size(current_database())"))
    assert result["trips_compressed"] > 0 and result["stops"] > 0
    assert result["itinerary_pattern"] > 0 and result["maple_v2_trip_major"] == 0
    assert result["maple_v2_stop_unified"] == 0
    dump(OUT / f"{mode}-database.json", result)
    return result

def benchmark_geometry():
    profile = os.environ.get("BENCH_GEOMETRY", "production")
    if profile == "production":
        return {"profile": profile, "days":35, "candidate_meters":1200, "max_seconds":900, "pre_days":7}
    if profile == "paper-style":
        return {"profile": profile, "days":7, "candidate_meters":200, "max_seconds":200, "pre_days":1}
    raise ValueError(f"unknown benchmark geometry: {profile}")


def experiment_settings():
    return {
        "dominance": True,
    
    }


def compile_mode(mode, first_day):
    url = database(mode)
    env = env_for(mode)
    cfg = config(url)
    rc = region_config(mode)
    dest = rc.parent / "switzerland.bin"
    started = time.perf_counter()
    run([binaries(mode) / "maple"], f"{mode}-maple.log", env=env, timeout=7200)
    ingestion = time.perf_counter() - started
    counts = table_counts(mode)
    run(["psql", url, "-v", "ON_ERROR_STOP=1", "-c", "ANALYZE"], f"{mode}-analyze.log")
    raw = subprocess.check_output([binaries(mode) / "gentian", "--region", "switzerland",
                                   "--regions-config", rc, "--list-chateaux"], env=env, text=True)
    selection = json.loads(raw)
    dump(OUT / f"{mode}-selection.json", selection)
    assert {s["onestop_feed_id"] for s in selection["sources"]} == {FEED}, selection
    started = time.perf_counter()
    geometry=benchmark_geometry()
    run([binaries(mode) / "gentian", "--region", "switzerland", "--regions-config", rc,
         "--first-utc-day", first_day, "--day-count", str(geometry["days"]),
         "--osr-dir", OSR, "--max-seconds", str(geometry["max_seconds"]), "--candidate-meters", str(geometry["candidate_meters"]),
         "--schedule-memory-mib", "128", "--scratch-dir", WORK / "scratch",
         "--build", "--output", dest], f"{mode}-gentian.log", env=env, timeout=7200)
    compile_seconds = time.perf_counter() - started
    info = json.loads(subprocess.check_output([binaries(mode) / "gentian", "--inspect-timetable", dest], text=True))
    assert info["route_count"] > 0 and {x["feed_id"] for x in info["sources"]} == {FEED}
    dump(OUT / f"{mode}-timetable.json", info)
    result = {"ingest_seconds": ingestion, "compile_seconds": compile_seconds,
              "database_bytes": counts["database_bytes"]}
    return result

def sizes(mode):
    folder = WORK / mode
    result = {p.name: p.stat().st_size for p in sorted(folder.glob("switzerland.*")) if p.is_file()}
    assert result["switzerland.bin"] > 0 and result["switzerland.routing-index.bin"] > 0
    return result

URBAN = {
    "zurich-hb--zurich-oerlikon", "zurich-altstetten--zurich-stadelhofen",
    "geneve-cornavin--geneva-carouge", "bern-hb--bern-wankdorf",
    "basel-sbb--basel-bad", "lausanne-gare--lausanne-ouchy",
}

def queries(day):
    landmarks = {x["id"]: x for x in json.loads((ROOT / "benchmarks/swiss_landmarks.json").read_text())}
    # Station and non-station endpoints, short/long, urban/intercity/alpine.
    landmarks.update({
        "zurich-polyterrasse": {"lat": 47.3767, "lon": 8.5480},
        "bern-bundeshaus": {"lat": 46.9466, "lon": 7.4441},
        "geneva-jet": {"lat": 46.2083, "lon": 6.1540},
        "lausanne-cathedral": {"lat": 46.5227, "lon": 6.6351},
        "lucerne-chapel-bridge": {"lat": 47.0515, "lon": 8.3075},
        "basel-munster": {"lat": 47.5560, "lon": 7.5929},
        "zurich-oerlikon": {"lat": 47.4115, "lon": 8.5440},
        "zurich-altstetten": {"lat": 47.3915, "lon": 8.4889},
        "zurich-stadelhofen": {"lat": 47.3667, "lon": 8.5486},
        "geneva-carouge": {"lat": 46.1852, "lon": 6.1395},
        "bern-wankdorf": {"lat": 46.9664, "lon": 7.4651},
        "basel-bad": {"lat": 47.5673, "lon": 7.6078},
        "lausanne-ouchy": {"lat": 46.5073, "lon": 6.6266},
    })
    pairs = [
        ("zurich-hb", "winterthur-hb"), ("geneve-cornavin", "lausanne-gare"),
        ("bern-hb", "basel-sbb"), ("zurich-hb", "geneve-cornavin"),
        ("luzern-bahnhof", "interlaken-ost"), ("brig-bahnhof", "zermatt-bahnhof"),
        ("chur-bahnhof", "st-moritz-bahnhof"), ("zurich-hb", "lugano-stazione"),
        ("zurich-polyterrasse", "bern-bundeshaus"), ("geneva-jet", "lausanne-cathedral"),
        ("lucerne-chapel-bridge", "basel-munster"),
        ("zurich-hb", "zurich-oerlikon"), ("zurich-altstetten", "zurich-stadelhofen"),
        ("geneve-cornavin", "geneva-carouge"), ("bern-hb", "bern-wankdorf"),
        ("basel-sbb", "basel-bad"), ("lausanne-gare", "lausanne-ouchy"),
    ]
    stamp = int(datetime(day.year, day.month, day.day, 8, 0,
                         tzinfo=ZoneInfo("Europe/Zurich")).timestamp())
    for a, b in pairs:
        name = a + "--" + b
        request = {"from": {k: landmarks[a][k] for k in ("lat", "lon")},
                   "to": {k: landmarks[b][k] for k in ("lat", "lon")},
                   "departure_unix_seconds": stamp, "access": [], "egress": [],
                   "direct_walk_seconds": None}
        path = OUT / f"{name}-request.json"
        dump(path, request)
        yield name, path
    yield from random_queries(day)

def random_queries(day):
    """Seeded random pairs of served stops, 3-120 km apart, 06:00-20:00 local."""
    count = int(os.environ.get("BENCH_RANDOM_QUERIES", "0"))
    if count <= 0:
        return
    rows = sql(database("main"), "SELECT ST_Y(point), ST_X(point) FROM gtfs.stops "
               "WHERE point IS NOT NULL AND (cardinality(route_types) > 0 OR cardinality(children_route_types) > 0) "
               "ORDER BY onestop_feed_id, gtfs_id").splitlines()
    stops = sorted({(round(float(a), 6), round(float(b), 6)) for a, b in (r.split("|") for r in rows)})
    assert len(stops) > 100, f"too few served stops: {len(stops)}"
    rng = random.Random(20261202)
    midnight = datetime(day.year, day.month, day.day, tzinfo=ZoneInfo("Europe/Zurich"))
    made = 0
    # Candidates; the main loop stops after `count` usable ones. Feed stops
    # outside the compiled Swiss region are skipped there (SkipQuery).
    seen = set()
    while made < count * 5:
        a, b = rng.sample(stops, 2)
        km = haversine_km(a, b)
        minute = rng.randrange(6 * 60, 20 * 60)
        if not 3 <= km <= 120 or (a,b,minute) in seen:
            continue
        seen.add((a,b,minute))
        name = f"random-{made:03d}"
        request = {"from": {"lat": a[0], "lon": a[1]}, "to": {"lat": b[0], "lon": b[1]},
                   "departure_unix_seconds": int((midnight + timedelta(minutes=minute)).timestamp()),
                   "access": [], "egress": [], "direct_walk_seconds": None}
        path = OUT / f"{name}-request.json"
        dump(path, request)
        made += 1
        yield name, path

class SkipQuery(Exception):
    """A random endpoint lies outside the compiled regions."""

def haversine_km(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))

def group_of(name):
    return "random" if name.startswith("random-") else "urban" if name in URBAN else "intercity"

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

    def __enter__(self):
        cmd = [binaries(self.mode) / "edelweiss", "--regions-config",
               WORK / "main" / "regions.toml", "--catenary-config",
               config(database(self.mode)), "--benchmark-stdin",
               "--database-url", database(self.mode)]
        start = time.perf_counter_ns()
        self.log = self.log_path.open("wb")
        try:
            self.process = subprocess.Popen([str(x) for x in cmd],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log,
                env=env_for(self.mode), text=True, encoding="utf-8", bufsize=1)
            self.reader = threading.Thread(target=self._read_stdout, daemon=True)
            self.reader.start()
            ready = self._receive(14400)
            startup_wall_ms = (time.perf_counter_ns() - start) / 1e6
            assert ready.get("ready") is True, f"{self.mode}: missing readiness record"
            assert ready.get("dominance_enabled") is False
            preparation = ready["preparation"]
            assert ready["pruning_preparation"]
            assert ready["precomputed_preparation"]
            assert bool(preparation) == any("legacy" in variants(s) for s in SPEEDS)
            for region in preparation:
                assert region["original_edges"] - region["retained_edges"] == region["certificates"]
                assert math.isfinite(region["preprocessing_ms"]) and region["preprocessing_ms"] >= 0
            self.startup = dict(ready, startup_wall_ms=startup_wall_ms)
            dump(OUT / f"{self.mode}-startup.json", self.startup)
            assert "precompiled routing index mapped" in self.log_path.read_text(errors="replace"), (
                f"routing index not mapped: {self.mode}")
            self.log_offset = self.log_path.stat().st_size
            return self
        except BaseException:
            self.close()
            raise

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

    def query(self, request, log_path, mode):
        value = json.loads(request.read_text())
        value["benchmarkPruningVariant"] = mode
        payload = json.dumps(value, separators=(",", ":"))
        start = time.perf_counter_ns()
        self.process.stdin.write(payload + "\n")
        self.process.stdin.flush()
        record = self._receive(300)
        wall = (time.perf_counter_ns() - start) / 1e6
        with self.log_path.open("rb") as f:
            f.seek(self.log_offset)
            log = f.read()
            self.log_offset = f.tell()
        log_path.write_bytes(log)
        # Fail rather than silently include any unexpected lazy index build.
        assert b"footpath dominance:" not in log, (
            f"{self.mode}: certificate construction during query; see {log_path}")
        return record, wall


def configure_filtra_window(day, zone):
    midnight = datetime(day.year, day.month, day.day, tzinfo=ZoneInfo(zone))
    # PING may look back/forward five days and advance its cursor six days.
    # Restrict certificates to the exact covered interval; fallback otherwise.
    before = int(os.environ.get("BENCH_FILTRA_PRE_DAYS", "1"))
    after = int(os.environ.get("BENCH_FILTRA_POST_DAYS", "2"))
    os.environ["BENCH_FILTRA_FROM"] = str(int((midnight-timedelta(days=before)).timestamp()))
    os.environ["BENCH_FILTRA_TO"] = str(int((midnight+timedelta(days=after)).timestamp()))

def prepare_persisted_filtra(timetable):
    cmd = [binaries("main") / "gentian", "--precompute-filtra", timetable,
           "--filtra-from-unix", os.environ["BENCH_FILTRA_FROM"],
           "--filtra-to-unix", os.environ["BENCH_FILTRA_TO"]]
    for speed in SPEEDS:
        cmd.extend(["--filtra-speed-mm-s", str(round(speed * 1000))])
    run(cmd, "filtra.log", timeout=7200)

@contextmanager
def benchmark_workers():
    # One persistent router means no duplicate OSR/timetable mappings or
    # variant-specific cache warmup. Each JSONL request chooses its own variant.
    with BenchmarkWorker("main") as worker:
        dump(OUT / "startup-and-preprocessing.json", worker.startup)
        yield worker


def query(workers, mode, name, request, iteration):
    prefix = OUT / f"{name}-{mode}-{iteration}"
    timing_path = prefix.with_suffix(".timings.json")
    record, wall = workers.query(request, prefix.with_suffix(".log"), mode)
    if "error" in record:
        if name.startswith("random-") and "is outside all" in record["error"]:
            raise SkipQuery(record["error"])
        raise RuntimeError(f"{prefix}: {record['error']}")
    response, timing = record["response"], record["timings"]
    dump(prefix.with_suffix(".response.json"), response)
    dump(timing_path, timing)
    stats = response["debugOutput"]["raptor"]
    timing.update(route_scan_ms=stats.get("route_scan_ms", 0),
                  walking_ms=stats.get("walking_ms", 0),
                  route_mark_ms=stats.get("route_mark_ms", 0),
                  route_scan_setup_ms=stats.get("route_scan_setup_ms", 0),
                  route_scan_merge_ms=stats.get("route_scan_merge_ms", 0))
    for key in WORK_COUNTERS:
        assert key in stats, f"{prefix}: missing instrumentation {key}"
        timing[key] = stats[key]
    for key in TIMING_FIELDS:
        assert isinstance(timing[key], (float, int)) and math.isfinite(timing[key]) and timing[key] >= 0
    request_value = json.loads(request.read_text())
    itineraries = response["itineraries"]
    # Compare all returned transit Pareto objectives and direct alternatives.
    # No-route cases are legitimate at different transfer speeds.
    signature = sorted({(kind, i["startTime"], i["endTime"], i["transfers"])
                        for kind, entries in (("transit", itineraries), ("direct", response.get("direct", [])))
                        for i in entries})
    return signature, {"route": name, "group": group_of(name.split("-speed-")[0]),
                       "speed": request_value["benchmarkTransferSpeed"],
                       "direction": "arrive-by" if "arrival_unix_seconds" in request_value else "depart-after",
                       "variant": mode, "round": iteration, "journey_count": len(itineraries),
                       "budget_exhausted": bool(stats.get("profile_budget_exhausted")),
                       "request_wall_ms": wall, **timing}

def run_query_rounds(workers, name, request, rounds, rows, parity_errors):
    original = json.loads(request.read_text())
    # Fixed cases exercise both directions. Alternating random cases by
    # seeded ID avoids doubling an already large experimental matrix.
    directions = (False, True) if not name.startswith("random-") else (int(name.split("-")[-1]) % 2 == 1,)
    for speed in SPEEDS:
        for reverse in directions:
            value = dict(original, pedestrianSpeed=speed, benchmarkTransferSpeed=speed,
                         max_journey_duration_seconds=12*3600, search_window_seconds=3600)
            if reverse:
                value["arrival_unix_seconds"] = value.pop("departure_unix_seconds")
            label = f"{name}-speed-{round(speed*1000):04d}-{'arrive' if reverse else 'depart'}"
            case_path = OUT / f"{label}-request.json"
            dump(case_path, value)
            modes = variants(speed)
            reference = None
            # Rotate execution order; always compare all variants, including
            # ones preceding main in the current order. Warmup is unmeasured.
            for iteration in range(rounds + 1):
                order = list(modes)
                random.Random(f"{label}:{iteration}").shuffle(order)
                results = {}
                for mode in order:
                    signature, sample = query(workers, mode, label, case_path, iteration)
                    results[mode] = (signature, sample)
                    if sample["budget_exhausted"]:
                        parity_errors.append({"route":label,"variant":mode,"round":iteration,"reason":"budget exhausted"})
                    if iteration:
                        rows.append(sample)
                        with (OUT / "samples.jsonl").open("a") as log:
                            log.write(json.dumps(sample, separators=(",", ":")) + "\n")
                baseline = results["main"][0]
                if reference is None:
                    reference = baseline
                for mode, (signature, sample) in results.items():
                    if signature != reference:
                        parity_errors.append({"route": label, "variant": mode, "round": iteration,
                                              "expected": reference, "actual": signature})
            dump(OUT / "parity-errors.json", parity_errors)

def percentile(xs, p):
    return sorted(xs)[max(0, math.ceil(len(xs) * p) - 1)]

def report(rows, builds, parity_errors):
    from collections import defaultdict
    fields = ["route", "group", "speed", "direction", "variant", "round", "journey_count",
              "budget_exhausted", *TIMING_FIELDS, "request_wall_ms", "route_scan_ms", "walking_ms", "route_mark_ms", "route_scan_setup_ms", "route_scan_merge_ms",
              *WORK_COUNTERS]
    with (OUT / "samples.csv").open("w") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    dump(OUT / "samples.json", rows)
    dump(OUT / "builds-and-sizes.json", builds)
    dump(OUT / "parity-errors.json", parity_errors)
    paired = defaultdict(list)
    for row in rows:
        paired[(row["route"], row["variant"])].append(row)
    invalid = {(e["route"], e["variant"]) for e in parity_errors}
    invalid |= {(r["route"],r["variant"]) for r in rows if r["budget_exhausted"]}
    def med(case, mode, metric):
        return statistics.median(r[metric] for r in paired[(case, mode)])
    startup = json.loads((OUT / "startup-and-preprocessing.json").read_text())
    lines = ["## Query-time transfer speed and pruning benchmark", "",
             "Same compiled timetable, index, router, database and query for paired variants.",
             "Nominal stored transfer seconds scaled at query time; station/GTFS minima stay fixed.",
             "Query-only timing; warmups and shared preprocessing excluded. Mismatched/incomplete pairs are excluded from speedups.",
             f"**Parity or budget failures: {len(parity_errors)}**", "",
             "### Shared files and one-time preparation", "",
             "| File | Bytes | MiB |", "|---|---:|---:|"]
    for name, build in builds.items():
        for file, size in sorted(build.get("sizes", {}).items()):
            lines.append(f"| {name}/{file} | {size:,} | {size/2**20:.3f} |")
        total = sum(build.get("sizes", {}).values())
        lines.append(f"| {name} total | {total:,} | {total/2**20:.3f} |")
    lines.append("")
    for region in startup["pruning_preparation"]:
        lines.append(f"- {region['region']}: nominal gap index {region['gap_index_heap_bytes']:,} estimated heap bytes; {region['preprocessing_ms']/1000:.3f} s preprocessing.")
    for region in startup["precomputed_preparation"]:
        lines.append(f"- {region['region']}: active-column masks {region['active_column_heap_bytes']:,} bytes, {region['active_column_preprocessing_ms']/1000:.3f}s")
        for v in region["views"]:
            lines.append(f"- {v['speed_mm_s']/1000:g} m/s: {v['original_edges']:,} original edges; single {v['single_edges']:,}; multi {v['multi_edges']:,}; FILTRA {v['filtra_edges']}; hybrid {v['hybrid_edges']}; coverage {v['coverage_heap_bytes']:,} bytes; Gentian FILTRA {v['filtra_ms']/1000:.3f}s; sidecar {v['filtra_sidecar_bytes']:,} bytes, load {v['filtra_load_ms']/1000:.3f}s, materialize {v['filtra_materialize_ms']/1000:.3f}s; customization {v['customization_ms']/1000:.3f}s")
            lines.append(f"  - Exact rounded-cost speed interval (mm/s): {v.get('filtra_speed_interval')}")
            lines.append(f"  - RAM adjacency bytes (single/multi/FILTRA/hybrid): {v['single_heap_bytes']}/{v['multi_heap_bytes']}/{v['filtra_heap_bytes']}/{v['hybrid_heap_bytes']}")
    for region in startup.get("preparation", []):
        lines.append(f"- Legacy: {region['certificates']:,} certificates; {region['preprocessing_ms']/1000:.3f}s preprocessing.")
    lines += [f"- Shared worker startup: {startup['startup_wall_ms']/1000:.3f}s", "",
              "### Paired query results", "",
              "| Speed m/s | Direction | Variant | Valid pairs | RAPTOR geo speedup | Query geo speedup | p50 RAPTOR ms | p95 RAPTOR ms | Footpath ratio | Stop event ratio |",
              "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    summaries = []
    for speed in SPEEDS:
        for direction in ("depart-after", "arrive-by"):
            all_cases = sorted({r["route"] for r in rows if r["speed"]==speed and r["direction"]==direction})
            for mode in variants(speed):
                cases = [c for c in all_cases if paired[(c, mode)] and paired[(c,"main")]
                         and (c,mode) not in invalid and (c,"main") not in invalid
                         and len(paired[(c,mode)])==len(paired[(c,"main")])]
                if not cases: continue
                geo = [statistics.geometric_mean(max(med(c,"main",metric),1e-3)/max(med(c,mode,metric),1e-3)
                                                 for c in cases) for metric in ("raptor_ms","query_total_ms")]
                times = [med(c,mode,"raptor_ms") for c in cases]
                def ratio(metric):
                    return sum(med(c,mode,metric) for c in cases)/max(1,sum(med(c,"main",metric) for c in cases))
                row = dict(speed=speed, direction=direction, variant=mode, valid_pairs=len(cases),
                           raptor_speedup=geo[0], query_speedup=geo[1], p50_raptor_ms=statistics.median(times),
                           p95_raptor_ms=percentile(times,.95), footpath_ratio=ratio("footpath_edges_examined"),
                           event_ratio=ratio("stop_events_scanned"),
                           counters={metric:sum(med(c,mode,metric) for c in cases) for metric in WORK_COUNTERS},
                           route_profile_ms={metric:sum(med(c,mode,metric) for c in cases) for metric in ("route_mark_ms","route_scan_ms","route_scan_setup_ms","route_scan_merge_ms","walking_ms")})
                summaries.append(row)
                lines.append(f"| {speed:g} | {direction} | {mode} | {len(cases)} | {geo[0]:.3f}x | {geo[1]:.3f}x | {row['p50_raptor_ms']:.1f} | {row['p95_raptor_ms']:.1f} | {row['footpath_ratio']:.3f} | {row['event_ratio']:.3f} |")
    lines += ["", "### Route profiling (sum of per-case medians, ms)", "", "| Speed | Direction | Variant | Mark | Scan | Setup (in scan) | Merge (in scan) | Walk |", "|---:|---|---|---:|---:|---:|---:|---:|"]
    for row in summaries:
        prof=row["route_profile_ms"]
        lines.append(f"| {row['speed']:g} | {row['direction']} | {row['variant']} | " + " | ".join(f"{v:.1f}" for v in prof.values()) + " |")
    dump(OUT / "variant-summary.json", summaries)
    if parity_errors:
        lines += ["", "First failures:"] + [f"- {e['route']} / {e['variant']}: {e.get('reason','Pareto mismatch')}" for e in parity_errors[:20]]
    text = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as fh:
            fh.write(text)
    print(text)
    assert rows, "no measured queries"
    assert not parity_errors, f"{len(parity_errors)} parity/budget failures"


def osm_candidates():
    requested = os.environ.get("BENCH_OSM_SOURCE", "auto")
    if requested == "auto":
        return AUTO_OSM_SOURCES
    if requested not in OSM_SOURCES:
        raise ValueError(f"unknown BENCH_OSM_SOURCE: {requested}")
    return (requested,)


def normalize_boundary(source, destination):
    """Normalize GeoJSON and bare provider coordinate arrays to MultiPolygon.

    GeoJSON explicitly uses longitude/latitude. A bare array has no CRS or
    axis declaration: accept either order only when the Swiss extent makes
    the interpretation unambiguous. Never replace a malformed boundary
    with a bounding box or silently discard a nonpolygonal member.
    """
    if source.suffix == ".poly":
        geojson_from_poly(source, destination)
        return
    value = json.loads(source.read_text())
    polygons = []

    def number(v):
        return type(v) in (int, float) and math.isfinite(v)

    def position(v):
        return (isinstance(v, list) and len(v) >= 2
                and all(number(x) for x in v))

    def ring(v):
        return isinstance(v, list) and bool(v) and all(position(p) for p in v)

    def polygon(v):
        return isinstance(v, list) and bool(v) and all(ring(r) for r in v)

    def swiss_xy(p):
        return 4 <= p[0] <= 12 and 44 <= p[1] <= 49

    def add(coords, bare=False):
        if not polygon(coords):
            raise ValueError("invalid OSM polygon coordinates")
        points = [p for r in coords for p in r]
        if bare:
            xy = all(swiss_xy(p) for p in points)
            yx = all(swiss_xy([p[1], p[0]]) for p in points)
            if xy == yx:
                raise ValueError("bare boundary array has ambiguous or non-Swiss coordinates")
            if yx:
                coords = [[[p[1], p[0], *p[2:]] for p in r] for r in coords]
        normalized = []
        for r in coords:
            # Bare provider rings can omit the repeated closing coordinate.
            if bare and r[0] != r[-1]:
                r = r + [r[0].copy()]
            if len(r) < 4 or r[0] != r[-1] or len({tuple(p[:2]) for p in r[:-1]}) < 3:
                raise ValueError("invalid OSM boundary ring")
            if not all(-180 <= p[0] <= 180 and -90 <= p[1] <= 90 for p in r):
                raise ValueError("invalid OSM boundary coordinate")
            normalized.append(r)
        polygons.append(normalized)

    def visit(v):
        if isinstance(v, dict):
            kind = v.get("type")
            if kind == "FeatureCollection":
                features = v.get("features")
                if not isinstance(features, list) or not features:
                    raise ValueError("empty or invalid OSM feature collection")
                for feature in features:
                    visit(feature)
            elif kind == "Feature":
                visit(v.get("geometry"))
            elif kind == "Polygon":
                add(v.get("coordinates"))
            elif kind == "MultiPolygon":
                coords = v.get("coordinates")
                if not isinstance(coords, list) or not coords:
                    raise ValueError("empty or invalid OSM MultiPolygon")
                for p in coords:
                    add(p)
            else:
                raise ValueError(f"unsupported OSM boundary object: {kind!r}")
        elif isinstance(v, list) and v:
            if all(isinstance(item, dict) for item in v):
                # Some publishers serialize an array of GeoJSON features.
                # Also accept explicit lat/lon or lat/lng position objects.
                if all("lat" in item and ("lon" in item or "lng" in item) for item in v):
                    add([[[item.get("lon", item.get("lng")), item["lat"]] for item in v]], bare=True)
                else:
                    for item in v:
                        visit(item)
            elif ring(v):
                add([v], bare=True)
            elif polygon(v):
                add(v, bare=True)
            elif all(polygon(p) for p in v):
                for p in v:
                    add(p, bare=True)
            else:
                raise ValueError("unsupported OSM boundary array structure")
        else:
            raise ValueError("empty or invalid OSM boundary")

    visit(value)
    if not polygons:
        raise ValueError("empty OSM boundary")
    dump(destination, {"type": "MultiPolygon", "coordinates": polygons})


def prepare_osm():
    attempts = []
    for source in osm_candidates():
        boundary_url, pbf_url = OSM_SOURCES[source]
        # Store each candidate separately. A rejected provider cannot
        # accidentally contribute files to the successful provider's pair.
        folder = WORK / "osm-inputs" / source
        folder.mkdir(parents=True, exist_ok=True)
        boundary = folder / ("boundary.poly" if boundary_url.endswith(".poly") else "boundary.json")
        geojson = folder / "switzerland.geojson"
        pbf = folder / "switzerland.osm.pbf"
        checked = folder / "switzerland.checked.osm.pbf"
        report = OUT / f"osm-integrity-{source}.json"
        report.unlink(missing_ok=True)
        try:
            print(f"Preparing OSM from {source}: {pbf_url}", flush=True)
            download(boundary_url, boundary)
            try:
                normalize_boundary(boundary, geojson)
            except (ValueError, TypeError, KeyError, AttributeError, IndexError) as error:
                raise ValueError(f"invalid {source} boundary: {error}") from error
            download(pbf_url, pbf)
            run([sys.executable, ROOT / "benchmarks/check_swiss_osm.py", pbf, checked, report],
                f"osm-integrity-{source}.log", timeout=3600)
            integrity = json.loads(report.read_text())
            # Never silently accept a failed/incomplete checker report.
            if integrity["status"] not in ("unchanged", "repaired"):
                raise ValueError("OSM integrity checker did not accept input")
            attempts.append({"source": source, "status": "accepted", "integrity": integrity})
            dump(OUT / "osm-source-attempts.json", attempts)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            attempt = {"source": source, "status": "rejected", "error": str(error)}
            if report.is_file():
                try:
                    attempt["integrity"] = json.loads(report.read_text())
                except (OSError, ValueError) as report_error:
                    attempt["integrity_report_error"] = str(report_error)
            attempts.append(attempt)
            dump(OUT / "osm-source-attempts.json", attempts)
            print(f"Rejected OSM source {source}: {error}", file=sys.stderr, flush=True)
            # The rejected PBF can be large. Keep the reports, not the data.
            checked.unlink(missing_ok=True)
            pbf.unlink(missing_ok=True)
            continue

        for src, name in ((boundary, "switzerland.boundary"),
                          (geojson, "switzerland.geojson"),
                          (pbf, "switzerland.osm.pbf"),
                          (checked, "switzerland.checked.osm.pbf")):
            target = WORK / name
            target.unlink(missing_ok=True)
            os.link(src, target)
        dump(OUT / "osm-integrity.json", integrity)
        return {"osm_source": source, "osm_attribution": "OpenStreetMap contributors, ODbL 1.0",
                "pbf_url": pbf_url, "pbf_sha256": digest(pbf),
                "pbf_bytes": pbf.stat().st_size,
                "checked_pbf_sha256": digest(checked),
                "checked_pbf_bytes": checked.stat().st_size,
                "osm_integrity": integrity,
                "boundary_url": boundary_url, "boundary_sha256": digest(boundary),
                "boundary_geojson_sha256": digest(geojson)}
    raise RuntimeError("All selected OSM providers failed; see osm-source-attempts.json")


def prepare_inputs():
    WORK.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(exist_ok=True)
    rounds = int(os.environ.get("BENCH_ROUNDS", "5"))
    assert 1 <= rounds <= 20
    day_text = os.environ.get("BENCH_SERVICE_DATE")
    day = date.fromisoformat(day_text) if day_text else datetime.now(ZoneInfo("Europe/Zurich")).date() + timedelta(days=1)
    if not day_text:
        while day.weekday() >= 5:
            day += timedelta(days=1)
    geometry=benchmark_geometry()
    experiment = experiment_settings()
    first_day = (day - date(1970, 1, 1)).days - geometry["pre_days"]
    manifest = OUT / "inputs.json"
    manifest.unlink(missing_ok=True)
    osm_inputs = prepare_osm()
    archive = WORK / "switzerland.zip"
    snapshot = download_snapshot(ATLAS, archive)
    dump(manifest, {"feed": FEED, **snapshot, **osm_inputs,
                    "service_date": day.isoformat(), "first_utc_day": first_day,
                    "days": geometry["days"], "geometry":geometry,
                    "experiment": experiment, "rounds": rounds})


def adopt_hypraptor_inputs():
    """Use the actual shared HypRAPTOR snapshot, never a fresh provider download."""
    manifest_path = OUT / "inputs.json"
    original = json.loads(manifest_path.read_text())
    dump(OUT / "hypraptor-inputs-original.json", original)
    for name, field in (("switzerland.zip", "gtfs_sha256"),
                        ("switzerland.osm.pbf", "pbf_sha256"),
                        ("switzerland.checked.osm.pbf", "checked_pbf_sha256"),
                        ("switzerland.boundary", "boundary_sha256"),
                        ("switzerland.geojson", "boundary_geojson_sha256")):
        if digest(WORK / name) != original[field]:
            raise ValueError(f"HypRAPTOR snapshot hash mismatch: {name}")
    if original["feed"] != FEED:
        raise ValueError("wrong HypRAPTOR feed")
    geometry = benchmark_geometry()
    day = date.fromisoformat(os.environ.get("BENCH_SERVICE_DATE") or original["service_date"])
    original.update(experiment=experiment_settings(), geometry=geometry, days=geometry["days"],
                    service_date=day.isoformat(), first_utc_day=(day-date(1970,1,1)).days-geometry["pre_days"],
                    rounds=int(os.environ.get("BENCH_ROUNDS", "2")),
                    hypraptor_run_id=os.environ["HYP_RUN_ID"])
    dump(manifest_path, original)

def prepared_inputs():
    manifest = json.loads((OUT / "inputs.json").read_text())
    if manifest.get("experiment") != experiment_settings():
        raise ValueError("prepared experiment settings differ from benchmark")
    for name, field in (("switzerland.zip", "gtfs_sha256"),
                        ("switzerland.osm.pbf", "pbf_sha256"),
                        ("switzerland.checked.osm.pbf", "checked_pbf_sha256"),
                        ("switzerland.boundary", "boundary_sha256"),
                        ("switzerland.geojson", "boundary_geojson_sha256")):
        if digest(WORK / name) != manifest[field]:
            raise ValueError(f"prepared input changed: {name}")
    source = manifest["osm_source"]
    if (manifest["feed"] != FEED or (not manifest.get("hypraptor_run_id") and source not in osm_candidates())
            or OSM_SOURCES.get(source) != (manifest["boundary_url"], manifest["pbf_url"])):
        raise ValueError("prepared inputs do not match the Swiss benchmark")
    rounds = int(os.environ.get("BENCH_ROUNDS", "5"))
    day = date.fromisoformat(manifest["service_date"])
    explicit_day = os.environ.get("BENCH_SERVICE_DATE")
    if rounds != manifest["rounds"] or (explicit_day and day != date.fromisoformat(explicit_day)):
        raise ValueError("prepared input settings differ from benchmark")
    if manifest.get("geometry") != benchmark_geometry():
        raise ValueError("prepared geometry differs from benchmark")
    return day, manifest["first_utc_day"], rounds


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


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--prepare-inputs", action="store_true")
    modes.add_argument("--use-prepared-inputs", action="store_true")
    modes.add_argument("--adopt-hypraptor-inputs", action="store_true")
    args = parser.parse_args()
    if args.prepare_inputs:
        prepare_inputs()
        return
    if args.adopt_hypraptor_inputs:
        adopt_hypraptor_inputs()
        return
    if not BASE_URL:
        raise ValueError("DATABASE_URL is required")
    for folder in ("temp/gtfs_zip", "temp/gtfs_uncompressed"):
        (ROOT / folder).mkdir(parents=True, exist_ok=True)
    if not args.use_prepared_inputs:
        prepare_inputs()
    day, first_day, rounds = prepared_inputs()
    cfg = config(BASE_URL)
    build_local_osr(cfg)
    (WORK / "v2.toml").write_text('feeds = []\n')
    run(["diesel", "migration", "run"], "migration.log")
    # Empty migrated database cloned before ingest: no stale attempts or
    # shared physical layout can contaminate either variant.
    # Both variants query the same immutable imported database.
    server_log = (OUT / "snapshot-server.log").open("w")
    server = subprocess.Popen([sys.executable, "-m", "http.server", "8765", "--bind", "127.0.0.1",
                               "--directory", str(WORK)], stdout=server_log, stderr=subprocess.STDOUT)
    try:
        from urllib.request import urlopen
        for attempt in range(50):
            try:
                with urlopen("http://127.0.0.1:8765/", timeout=1):
                    break
            except OSError:
                time.sleep(.2)
        else:
            raise RuntimeError("local snapshot HTTP server did not start")
        patch_atlas("http://127.0.0.1:8765/switzerland.zip")
        builds = {}
        builds["main"] = compile_mode("main", first_day)
        configure_filtra_window(day, "Europe/Zurich")
        prepare_persisted_filtra(WORK / "main" / "switzerland.bin")
        builds["main"]["sizes"] = sizes("main")
        dump(OUT / "builds-and-sizes.json", builds)
        rows = []
        parity_errors = []
        regression_status = {}
        random_target = int(os.environ.get("BENCH_RANDOM_QUERIES", "0"))
        random_done = random_skipped = 0
        with benchmark_workers() as workers:
            early = {}
            if 1.2 in SPEEDS and random_target >= 1000:
                targets = {"random-018", "random-808"}
                for name, request in random_queries(day):
                    if name not in targets:
                        continue
                    run_query_rounds(workers, name, request, rounds, rows, parity_errors)
                    label = f"{name}-speed-1200-depart"
                    failures = [e for e in parity_errors if e["route"] == label]
                    regression_status[name] = {"request": json.loads(request.read_text()), "failures": failures}
                    print(f"Swiss dominance regression {label}: {len(failures)} failures", flush=True)
                    dump(OUT / "swiss-regression-status.json", regression_status)
                    assert not failures, f"Swiss regression failed: {label}"
                    early[name] = True
                    if targets == early.keys():
                        break
                assert targets == early.keys(), "missing Swiss regression requests"
            for name, request in queries(day):
                if name.startswith("random-") and random_done >= random_target:
                    break
                try:
                    if name not in early:
                        run_query_rounds(workers, name, request, rounds, rows, parity_errors)
                    if name in {"random-018", "random-808"} and 1.2 in SPEEDS:
                        label = f"{name}-speed-1200-depart"
                        failures = [e for e in parity_errors if e['route'] == label]
                        regression_status[name] = {"request": json.loads(request.read_text()), "failures": failures}
                        print(f"Swiss dominance regression {label}: {len(failures)} failures", flush=True)
                        dump(OUT / "swiss-regression-status.json", regression_status)
                except SkipQuery as reason:
                    random_skipped += 1
                    print(f"Skipping {name}: {reason}", flush=True)
                    rows[:] = [r for r in rows if not r["route"].startswith(name+"-speed-")]
                    parity_errors[:] = [e for e in parity_errors if not e["route"].startswith(name+"-speed-")]
                    continue
                random_done += name.startswith("random-")
        print(f"Random queries: {random_done} measured, {random_skipped} skipped (outside regions)", flush=True)
        assert random_done == random_target, "insufficient random queries"
        if 1.2 in SPEEDS and random_target >= 1000:
            missing = {"random-018", "random-808"} - regression_status.keys()
            assert not missing, f"Swiss regression cases not measured: {sorted(missing)}"
        report(rows, builds, parity_errors)
    finally:
        server.terminate()
        server.wait(timeout=10)
        server_log.close()

if __name__ == "__main__":
    main()