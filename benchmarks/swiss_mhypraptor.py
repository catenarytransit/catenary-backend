#!/usr/bin/env python3
"""Compare the unmodified main routing executable against flat HypRAPTOR.
Both use one Swiss GTFS snapshot, one OSR graph, and one runner.
The shared timetable is produced by the corrected experimental Gentian.
"""
import argparse
import csv
from datetime import date, datetime, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import re
import random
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
VARIANTS = ("main", "mhypraptor")
BASE_URL = os.environ.get("DATABASE_URL", "")
BIN = ROOT / "target/release"
MAIN_BIN = ROOT / "benchmark-bin/main"

def binaries(mode):
    return MAIN_BIN if mode == "main" else BIN

sys.path.insert(0, str(ROOT / "src/routing_regions"))
from prepare_socal_test import geojson_from_poly
from run_timed_query import TIMING_FIELDS

def run(cmd, log, env=None, timeout=None):
    # Keep full logs as artifacts, but also show long native stages live.
    # Wait with a timeout independently of the output reader, including
    # when the child is silent. Merge stderr to preserve message order.
    args = [str(x) for x in cmd]
    live = log.endswith("-gentian.log") or log == "mhypraptor-preprocess.log"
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
name = "Swiss flat HypRAPTOR benchmark"
geojson = ["{WORK / 'switzerland.geojson'}"]
""")
    return target

def database(mode):
    return BASE_URL

def env_for(mode):
    return dict(os.environ, DATABASE_URL=database(mode),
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
    # Gentian's approximate pruning and bus-only OSR limit are common to every
    # routing variant. Keep these graph-changing settings in the input manifest.
    bus_policy = {"max_bus_transfer_meters": 500, "prune_redundant_bus_footpaths": True}
    if profile == "production":
        return {"profile": profile, "days":35, "candidate_meters":1200, "max_seconds":900, "pre_days":7, **bus_policy}
    if profile == "paper-style":
        return {"profile": profile, "days":7, "candidate_meters":200, "max_seconds":200, "pre_days":1, **bus_policy}
    raise ValueError(f"unknown benchmark geometry: {profile}")


def gentian_bus_args(geometry):
    args = ["--max-bus-transfer-meters", str(geometry["max_bus_transfer_meters"])]
    if geometry["prune_redundant_bus_footpaths"]:
        args.append("--prune-redundant-bus-footpaths")
    return args


def experiment_settings():
    # Share parsing and package-version discovery with the actual partitioner.
    # This is called after dependency installation, before expensive downloads.
    from kahypar_partition import partition_settings

    def nonnegative_number(name, default):
        value = float(os.environ.get(name, default))
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"{name} must be a finite nonnegative number")
        return value

    def positive_integer(name, default):
        value = int(os.environ.get(name, default))
        if value <= 0:
            raise ValueError(f"{name} must be positive")
        return value

    footpaths = os.environ.get("MHYPRAPTOR_PARTITION_FOOTPATH_METERS", "all")
    footpath_limit = ("all" if footpaths.lower() == "all" else
                      nonnegative_number("MHYPRAPTOR_PARTITION_FOOTPATH_METERS", "all"))
    policy = os.environ.get("MHYPRAPTOR_FOOTPATH_POLICY", "off")
    if policy not in ("off", "count", "prune"):
        raise ValueError("MHYPRAPTOR_FOOTPATH_POLICY must be off, count or prune")
    if os.environ.get("MHYPRAPTOR_FILL_VARIANT", "incident") not in ("incident", "one-cell", "one-cell-departure"):
        raise ValueError("MHYPRAPTOR_FILL_VARIANT must be incident, one-cell or one-cell-departure")
    if int(os.environ.get("MHYPRAPTOR_FILL_BUDGET_SECONDS", "0")) < 0:
        raise ValueError("MHYPRAPTOR_FILL_BUDGET_SECONDS must be nonnegative (0 = unlimited)")
    vertex_weight = os.environ.get("MHYPRAPTOR_VERTEX_WEIGHT", "stop-events")
    if vertex_weight not in ("stops", "trips", "trip-instances", "stop-events", "fifo-slots", "fifo-lookup"):
        raise ValueError("invalid MHYPRAPTOR_VERTEX_WEIGHT")
    alpha = nonnegative_number("MHYPRAPTOR_FIFO_LOOKUP_ALPHA", "1")
    affinity = nonnegative_number("MHYPRAPTOR_STATION_AFFINITY", "1")
    if alpha > 10 or affinity > 8:
        raise ValueError("FIFO alpha or station affinity out of range")
    return {
        "partition": partition_settings(),
        "vertex_weight": vertex_weight,
        "fifo_lookup_alpha": alpha,
        "station_affinity": affinity,
        "fill_diagnostics": os.environ.get("MHYPRAPTOR_FILL_DIAGNOSTICS", "0") == "1",
        "query_diagnostics": os.environ.get("BENCH_QUERY_DIAGNOSTICS", "0") == "1",
        "partition_only": os.environ.get("MHYPRAPTOR_PARTITION_ONLY", "0") == "1",
        "partition_footpath_meters": footpath_limit,
        "backbone_km": nonnegative_number("MHYPRAPTOR_BACKBONE_KM", "0"),
        "footpath_policy": policy,
        "filtered_adjacency": os.environ.get("MHYPRAPTOR_FILTERED_ADJACENCY", "0") == "1",
        "experiment_case": os.environ.get("BENCH_EXPERIMENT_CASE","custom"),
        "query_mode": os.environ.get("BENCH_QUERY_MODE","cr"),
        "cut_endpoints": os.environ.get("MHYPRAPTOR_CUT_ENDPOINTS","1") != "0",
        "cr_cost_guard": os.environ.get("MHYPRAPTOR_CR_COST_GUARD","1") != "0",
        "min_distance_km": nonnegative_number("MHYPRAPTOR_MIN_DISTANCE_KM","0"),
        "fill_budget_seconds": int(os.environ.get("MHYPRAPTOR_FILL_BUDGET_SECONDS", "0")),
        "cell_workers": positive_integer("MHYPRAPTOR_CELL_WORKERS", "2"),
        "fill_variant": os.environ.get("MHYPRAPTOR_FILL_VARIANT", "incident"),
        # Null records the automatic Rust worker selection, rather than
        # guessing available_parallelism from Python's different CPU API.
        "fill_workers": (positive_integer("MHYPRAPTOR_FILL_WORKERS", "1")
                         if "MHYPRAPTOR_FILL_WORKERS" in os.environ else None),
        "require_temporal_fill": os.environ.get("MHYPRAPTOR_REQUIRE_TEMPORAL_FILL", "0") == "1",
    }


def preprocessing_artifacts(sidecar):
    for suffix, name in (
        (".hypergraph.json", "mt-kahypar-hypergraph.json"),
        (".vertex-partitions.json", "mt-kahypar-vertex-partitions.json"),
        (".partitions.json", "mt-kahypar-route-partitions.json"),
        (".partition-diagnostics.json", "mt-kahypar-partition-diagnostics.json"),
        (".boundary-diagnostics.json", "partition-boundary-diagnostics.json"),
        (".diagnostics.json", "partition-layout-diagnostics.json"),
        (".fragmentation-diagnostics.json", "partition-fragmentation-diagnostics.json"),
    ):
        yield sidecar.with_suffix(suffix), OUT / name


def preprocess_timetable(timetable, sidecar):
    artifacts = list(preprocessing_artifacts(sidecar))
    # A reused benchmark directory must never publish the previous attempt's
    # successful diagnostics after the current attempt fails earlier.
    for source, target in artifacts:
        source.unlink(missing_ok=True)
        target.unlink(missing_ok=True)
    try:
        run([BIN / "mhypraptor-index", timetable, sidecar],
            "mhypraptor-preprocess.log",
            timeout=(None if int(os.environ.get("MHYPRAPTOR_FILL_BUDGET_SECONDS", "0")) == 0
                     else int(os.environ["MHYPRAPTOR_FILL_BUDGET_SECONDS"]) + 600))
    finally:
        # The hypergraph and candidate diagnostics precede expensive fill-in.
        # Preserve everything this attempt produced, even on native failure,
        # Python exceptions or a preprocessing timeout.
        for source, target in artifacts:
            if source.is_file():
                shutil.copyfile(source, target)


def compile_mode(mode, first_day, *, gentian_mode=None):
    # Keep the Maple ingestion and database selection independent from the
    # compiler revision. Both routing executables must read the same correctly
    # encoded v6 event sequence; the pinned main Gentian inverted dwell slots.
    gentian_mode = gentian_mode or mode
    gentian = binaries(gentian_mode) / "gentian"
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
    raw = subprocess.check_output([gentian, "--region", "switzerland",
                                   "--regions-config", rc, "--list-chateaux"], env=env, text=True)
    selection = json.loads(raw)
    dump(OUT / f"{mode}-selection.json", selection)
    assert {s["onestop_feed_id"] for s in selection["sources"]} == {FEED}, selection
    started = time.perf_counter()
    geometry=benchmark_geometry()
    run([gentian, "--region", "switzerland", "--regions-config", rc,
         "--first-utc-day", first_day, "--day-count", str(geometry["days"]),
         "--osr-dir", OSR, "--max-seconds", str(geometry["max_seconds"]), "--candidate-meters", str(geometry["candidate_meters"]),
         "--schedule-memory-mib", "128", "--scratch-dir", WORK / "scratch",
         *gentian_bus_args(geometry), "--build", "--output", dest], f"{mode}-gentian.log", env=env, timeout=7200)
    compile_seconds = time.perf_counter() - started
    info = json.loads(subprocess.check_output([gentian, "--inspect-timetable", dest], text=True))
    assert info["route_count"] > 0 and {x["feed_id"] for x in info["sources"]} == {FEED}
    dump(OUT / f"{mode}-timetable.json", info)
    revision_file = OUT / ("main-revision.txt" if gentian_mode == "main" else "experimental-revision.txt")
    result = {"ingest_seconds": ingestion, "compile_seconds": compile_seconds,
              "database_bytes": counts["database_bytes"],
              "gentian_variant": gentian_mode,
              "gentian_bus_policy": {key: geometry[key] for key in
                                     ("max_bus_transfer_meters", "prune_redundant_bus_footpaths")},
              "gentian_revision": revision_file.read_text().strip() if revision_file.exists() else None}
    return result

def sizes(mode):
    folder = WORK / mode
    result = {p.name: p.stat().st_size for p in sorted(folder.glob("switzerland.*")) if p.is_file()}
    assert result["switzerland.bin"] > 0 and result["switzerland.routing-index.bin"] > 0
    result["total_binary_bytes"] = sum(v for k, v in result.items() if k.endswith(".bin"))
    result["fill_in_index_bytes"] = result.get("switzerland.mhypraptor.json", 0) + result.get("switzerland.mhypraptor.bin", 0)
    result["total_routing_data_bytes"] = result["total_binary_bytes"] + result.get("switzerland.mhypraptor.json", 0)
    return result

URBAN = {
    "zurich-hb--zurich-oerlikon", "zurich-altstetten--zurich-stadelhofen",
    "geneve-cornavin--geneva-carouge", "bern-hb--bern-wankdorf",
    "basel-sbb--basel-bad", "lausanne-gare--lausanne-ouchy",
}

DISTANCE_BANDS = ((0, 5), (5, 20), (20, 50), (50, 100), (100, float("inf")))
RANDOM_SEED = 20261205

def distance_km(a, b):
    lat1, lat2 = math.radians(a["lat"]), math.radians(b["lat"])
    dlat = lat2 - lat1
    dlon = math.radians(b["lon"] - a["lon"])
    h = math.sin(dlat/2)**2 + math.cos(lat1)*math.cos(lat2)*math.sin(dlon/2)**2
    return 12742 * math.asin(math.sqrt(min(1, max(0, h))))

def distance_band(km):
    return next(f"{lo}-{hi} km" if math.isfinite(hi) else f"{lo}+ km"
                for lo, hi in DISTANCE_BANDS if lo <= km < hi)

def generate_station_pairs(archive, day, count=1000):
    # Collapse platforms onto their GTFS parent station where available.
    # Only stops served by trips are candidates; retain unparented bus stops.
    import io
    with zipfile.ZipFile(archive) as z:
        def records(name):
            return csv.DictReader(io.TextIOWrapper(z.open(name), encoding="utf-8-sig"))
        stops = {r["stop_id"]: r for r in records("stops.txt")}
        served = {r["stop_id"] for r in records("stop_times.txt")}
    stations = {}
    for sid in sorted(served):
        if sid not in stops:
            continue
        row = stops[sid]
        parent = row.get("parent_station") or sid
        root = stops.get(parent, row)
        try:
            lat, lon = float(root["stop_lat"]), float(root["stop_lon"])
        except (ValueError, KeyError):
            continue
        if not (45.7 <= lat <= 48 and 5.8 <= lon <= 10.7):
            continue
        stations[parent] = {"id": parent, "lat": lat, "lon": lon}
    pool = [stations[k] for k in sorted(stations)]
    rng = random.Random(RANDOM_SEED)
    buckets = [[] for _ in DISTANCE_BANDS]
    quotas = [count//5 + (i < count%5) for i in range(5)]
    seen = set()
    stamp = int(datetime(day.year, day.month, day.day, 8, tzinfo=ZoneInfo("Europe/Zurich")).timestamp())
    for _ in range(2_000_000):
        if all(len(b) == q for b,q in zip(buckets,quotas)):
            break
        a,b = rng.sample(pool,2)
        key = tuple(sorted((a["id"],b["id"])))
        if key in seen:
            continue
        km = distance_km(a,b)
        if km == 0:
            continue
        i = next(i for i,(lo,hi) in enumerate(DISTANCE_BANDS) if lo <= km < hi)
        if len(buckets[i]) >= quotas[i]:
            continue
        seen.add(key)
        buckets[i].append({"origin":a,"destination":b,"distance_km":km,
                           "distance_band":distance_band(km),"departure_unix_seconds":stamp})
    pairs = [p for bucket in buckets for p in bucket]
    assert len(pairs) == count, "Could not populate all random distance strata"
    rng.shuffle(pairs)
    for i,p in enumerate(pairs):
        p["name"] = f"random-{i:04d}"
    return pairs

def random_queries():
    for pair in json.loads((OUT / "station-pairs.json").read_text()):
        request = {"from": {k:pair["origin"][k] for k in ("lat","lon")},
                   "to": {k:pair["destination"][k] for k in ("lat","lon")},
                   "departure_unix_seconds":pair["departure_unix_seconds"],
                   "access":[],"egress":[],"direct_walk_seconds":None}
        path = OUT / (pair["name"] + "-request.json")
        dump(path, request)
        yield pair, path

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

class OutsideTransitRegion(RuntimeError):
    """An explicit native endpoint coverage rejection, not a routing failure."""


class QueryBudgetExhausted(AssertionError):
    """An incomplete native query; record it as a failure, never as a sample."""


def query(mode, name, request, iteration, partition_enabled=True, diagnostic_mode=None,
          query_mode=None):
    label = ("diagnostic-" + diagnostic_mode if diagnostic_mode is not None else
             "same-engine-retained-routes" if query_mode == "retained-routes" else
             mode if partition_enabled else "same-engine-unpartitioned")
    prefix = OUT / f"{name}-{label}-{iteration}"
    timing_path = prefix.with_suffix(".timings.json")
    cfg = config(database(mode))
    rc = WORK / mode / "regions.toml"
    env = env_for(mode)
    env.pop("EDELWEISS_MHYPRAPTOR_INDEX", None)
    env["MHYPRAPTOR_DIAGNOSTICS"] = "1" if diagnostic_mode is not None else "0"
    env["MHYPRAPTOR_QUERY_MODE"] = (diagnostic_mode or query_mode or os.environ.get("BENCH_QUERY_MODE", "cr")
                                    if mode == "mhypraptor" and (partition_enabled or diagnostic_mode is not None)
                                    else "unrestricted")
    if mode == "mhypraptor" and (partition_enabled or diagnostic_mode is not None):
        env["EDELWEISS_MHYPRAPTOR_INDEX"] = str(WORK / mode / "switzerland.mhypraptor.json")
    cmd = [binaries(mode) / "edelweiss", "--regions-config", rc, "--catenary-config", cfg,
           "--query", request, "--query-timings", timing_path, "--database-url", database(mode)]
    start = time.perf_counter_ns()
    with prefix.with_suffix(".response.json").open("w") as stdout, prefix.with_suffix(".log").open("w") as stderr:
        p = subprocess.run([str(x) for x in cmd], env=env, stdout=stdout, stderr=stderr, timeout=300)
    wall = (time.perf_counter_ns() - start) / 1e6
    log = prefix.with_suffix(".log").read_text()
    if p.returncode != 0:
        # Do not hide the native error inside a downloadable artifact.
        print(f"Query {prefix.name} exited {p.returncode}:\n{log[-12000:]}", file=sys.stderr, flush=True)
        if name.startswith("random-") and re.search(
                r"^Error: (?:origin|destination|source) is outside all compiled transit regions\s*$",
                log, re.MULTILINE):
            raise OutsideTransitRegion(f"{prefix}: endpoint outside compiled transit regions")
        raise RuntimeError(f"{prefix} failed with exit {p.returncode}")
    assert "precompiled routing index mapped" in log, f"routing index not mapped: {prefix}"
    response = json.loads(prefix.with_suffix(".response.json").read_text())
    timing = json.loads(timing_path.read_text())
    stats = response["debugOutput"]["raptor"]
    if mode == "mhypraptor" and (partition_enabled or diagnostic_mode is not None):
        assert "MhypRAPTOR fill-in loaded" in log, f"fill-in was not loaded at startup: {prefix}"
        if diagnostic_mode != "unrestricted":
            assert stats["mhypraptor_allowed_routes"] is not None, f"partition stats absent: {prefix}"
    if diagnostic_mode is not None:
        assert stats.get("detailed") is not None, f"missing detailed routing diagnostics: {prefix}"
        assert stats["detailed"].get("endpoint_activation") is not None, f"missing endpoint trace: {prefix}"
    timing.update(route_scan_ms=stats.get("route_scan_ms",0),
                  route_mark_ms=stats.get("mhypraptor_route_mark_ms",0),
                  walking_ms=stats.get("walking_ms",0),
                  footpath_edges_examined=stats.get("footpath_edges_examined",0),
                  footpaths_no_boarding=stats.get("mhypraptor_footpaths_no_boarding",0),
                  footpaths_pruned=stats.get("mhypraptor_footpaths_pruned",0),
                  transport_lookup_calls=stats.get("transport_lookup_calls",0),
                  transport_lookup_probes=stats.get("transport_lookup_probes",0),
                  compressed_stop_events=stats.get("mhypraptor_compressed_stop_events",0),
                  native_stop_events=stats.get("mhypraptor_native_stop_events",0),
                  experiment_case=os.environ.get("BENCH_EXPERIMENT_CASE","custom"),
                  effective_query_mode=env["MHYPRAPTOR_QUERY_MODE"],
                  source_cells=stats.get("mhypraptor_source_cells",0),
                  target_cells=stats.get("mhypraptor_target_cells",0),
                  expanded_routes=stats.get("mhypraptor_expanded_routes",0),
                  routes_scanned=stats["routes_scanned"],
                  stop_events_scanned=stats["stop_events_scanned"],
                  allowed_routes=stats.get("mhypraptor_allowed_routes"),
                  total_routes=stats.get("mhypraptor_total_routes"),
                  partition_setup_ms=stats.get("mhypraptor_setup_ms", 0),
                  active_cells=stats.get("mhypraptor_active_cells"),
                  total_cells=stats.get("mhypraptor_total_cells", 0),
                  restricted_routes=stats.get("mhypraptor_restricted_routes", 0),
                  groups_considered=stats.get("mhypraptor_groups_considered", 0),
                  groups_scanned=stats.get("mhypraptor_groups_scanned", 0))
    if stats.get("profile_budget_exhausted"):
        raise QueryBudgetExhausted(f"query budget exhausted: {prefix}")
    for key in TIMING_FIELDS:
        assert isinstance(timing[key], (float, int)) and math.isfinite(timing[key]) and timing[key] >= 0
    itineraries = response["itineraries"]
    if not name.startswith("random-"):
        assert itineraries, f"{prefix}: no transit itineraries; inspect logs"
    # Compare Pareto objectives, not volatile internal source attempt IDs.
    signature = sorted({(i["startTime"], i["endTime"], i["transfers"]) for i in itineraries})
    sample = {"route": name, "group": "urban" if name in URBAN else "intercity", "variant": label, "round": iteration,
              "journey_count": len(itineraries), "cli_wall_ms": wall, **timing}
    if diagnostic_mode is not None:
        sample["detailed"] = stats["detailed"]
    return signature, sample


def cell_workload(detailed, route_cells):
    """Assign original-route work to its cell, never double-count shared CR chains."""
    cells = {}
    active = int(detailed["endpoint_activation"]["active_mask"])
    for route, metrics in detailed["original_routes"].items():
        cell = route_cells[int(route)]
        row = cells.setdefault(str(cell), {})
        for key, value in metrics.items():
            row[key] = row.get(key, 0) + value
    total = sum(row.get("stop_slots", 0) for row in cells.values())
    inside = sum(row.get("stop_slots", 0) for c, row in cells.items() if active & (1 << int(c)))
    return {"cells": cells, "original_stop_slots": total,
            "original_stop_slots_in_endpoint_cells": inside,
            "original_fraction_in_endpoint_cells": inside / total if total else None}


def diagnostic_queries(day, route_cells, expected):
    # Every pass is separate from the measured samples; diagnostic worker
    # timers sum task times, not wall times. The retained-routes control is
    # NOT HypRAPTOR-r (it restores all events on each retained route).
    results = []
    errors = []
    for name, request in queries(day):
        for mode in dict.fromkeys(("unrestricted", "mask-only", "retained-routes", os.environ.get("BENCH_QUERY_MODE", "cr"))):
            try:
                sig, row = query("mhypraptor", name, request, 0, diagnostic_mode=mode)
                row["cell_workload"] = cell_workload(row["detailed"], route_cells)
                row["pareto_matches"] = sig == expected[name]
                if not row["pareto_matches"]:
                    errors.append({"route": name, "variant": row["variant"],
                                   "expected": expected[name], "actual": sig})
                results.append(row)
            except Exception as error:
                errors.append({"route": name, "variant": "diagnostic-" + mode, "error": str(error)})
            # Preserve every completed diagnostic even if a later query fails.
            dump(OUT / "diagnostic-samples.json", results)
            dump(OUT / "diagnostic-errors.json", errors)
    return errors


def percentile(xs, p):
    return sorted(xs)[max(0, math.ceil(len(xs) * p) - 1)]

def report(rows, builds, parity_errors):
    with (OUT / "samples.csv").open("w") as f:
        fields = ["route", "group", "variant", "round", "journey_count", "raptor_ms", "query_total_ms", "cli_wall_ms", "routes_scanned", "stop_events_scanned", "allowed_routes", "total_routes", "partition_setup_ms", "active_cells", "total_cells", "restricted_routes", "groups_considered", "groups_scanned", "footpaths_no_boarding", "footpaths_pruned"]
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    dump(OUT / "samples.json", rows)
    dump(OUT / "builds-and-sizes.json", builds)
    lines = ["## Swiss flat HypRAPTOR benchmark", "",
             "All latencies in ms. One excluded warm-up per route/variant; each sample starts a fresh CLI process.",
             "RAPTOR is the engine phase, not OSR or process startup. P95 is nearest-rank (small samples).",
             "GTFS source: https://opentransportdata.swiss (via Catenary Atlas).", "",
             "| Variant | Main timetable bytes | Routing index bytes | Fill-in index bytes | Total routing data bytes | DB bytes | Maple s | Gentian s |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for mode in VARIANTS:
        b = builds[mode]
        s = b["sizes"]
        lines.append(f"| {mode} | {s['switzerland.bin']:,} | {s['switzerland.routing-index.bin']:,} | {s['fill_in_index_bytes']:,} | {s['total_routing_data_bytes']:,} | {b['database_bytes']:,} | {b['ingest_seconds']:.1f} | {b['compile_seconds']:.1f} |")
    lines += ["", "| Binary metric | Main bytes | Experimental bytes | Reduction | Main / experimental |",
              "|---|---:|---:|---:|---:|"]
    for key in ("switzerland.bin", "switzerland.routing-index.bin", "fill_in_index_bytes", "total_routing_data_bytes"):
        a = builds["main"]["sizes"][key]
        b = builds["mhypraptor"]["sizes"][key]
        reduction = f"{(1-b/a)*100:.2f}%" if a else "new index"
        ratio = f"{a/b:.3f}x" if a and b else "—"
        lines.append(f"| {key} | {a:,} | {b:,} | {reduction} | {ratio} |")
    lines += ["", "| Route | Variant | N | RAPTOR median | RAPTOR p95 | Query median | CLI median | Speedup vs main |",
              "|---|---|---:|---:|---:|---:|---:|---:|"]
    for route in dict.fromkeys(r["route"] for r in rows):
        base = statistics.median(r["raptor_ms"] for r in rows if r["route"] == route and r["variant"] == "main")
        for mode in VARIANTS:
            samples = [r for r in rows if r["route"] == route and r["variant"] == mode]
            median = statistics.median(r["raptor_ms"] for r in samples)
            speedup = base / median if median else float("inf")
            lines.append(f"| {route} | {mode} | {len(samples)} | {median:.3f} | {percentile([r['raptor_ms'] for r in samples], .95):.3f} | {statistics.median(r['query_total_ms'] for r in samples):.3f} | {statistics.median(r['cli_wall_ms'] for r in samples):.3f} | {speedup:.2f}x |")
    lines += ["", "| Route | Median routes scanned (main) | Median routes scanned (fill-in) | Allowed / total | Mask setup ms |",
              "|---|---:|---:|---:|---:|"]
    for route in dict.fromkeys(r["route"] for r in rows):
        base = [r for r in rows if r["route"] == route and r["variant"] == "main"]
        exp = [r for r in rows if r["route"] == route and r["variant"] == "mhypraptor"]
        lines.append(f"| {route} | {statistics.median(r['routes_scanned'] for r in base):.0f} | {statistics.median(r['routes_scanned'] for r in exp):.0f} | {statistics.median(r['allowed_routes'] for r in exp):.0f}/{exp[0]['total_routes']} | {statistics.median(r['partition_setup_ms'] for r in exp):.3f} |")
    experimental = [r for r in rows if r["variant"] == "mhypraptor"]
    pruned = sum(r["allowed_routes"] < r["total_routes"] for r in experimental)
    lines += ["", f"Samples with a reduced allowed-route set: {pruned}/{len(experimental)}.",
              "A full-network fallback is not evidence of a HypRAPTOR speedup.",
              f"Pareto objective parity mismatches: {len(parity_errors)}.",
              "See builds-and-sizes.json for binary sizes and partition preprocessing.",
              "", "| Group | Routes | Geometric mean RAPTOR speedup | Geometric mean query speedup |",
              "|---|---:|---:|---:|"]
    for group in ("urban", "intercity"):
        names = sorted({r["route"] for r in rows if r["group"] == group})
        ratios = []
        for metric in ("raptor_ms", "query_total_ms"):
            ratios.append(statistics.geometric_mean(
                statistics.median(r[metric] for r in rows if r["route"] == n and r["variant"] == "main")
                / statistics.median(r[metric] for r in rows if r["route"] == n and r["variant"] == "mhypraptor")
                for n in names))
        lines.append(f"| {group} | {len(names)} | {ratios[0]:.3f}x | {ratios[1]:.3f}x |")
    text = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text)
    print(text)
    dump(OUT / "parity-errors.json", parity_errors)

def random_distance_report(samples, pairs, errors):
    # Paired per-query timing ratios; never pool preprocessing or CLI startup.
    by_name = {}
    for row in samples:
        by_name.setdefault(row["route"], {})[row["variant"]] = row
    groups = {}
    for pair in pairs:
        group = groups.setdefault(pair["distance_band"], [])
        matched = by_name.get(pair["name"], {})
        if all(k in matched for k in ("main","mhypraptor","same-engine-unpartitioned")):
            group.append(matched)
    result = []
    for band, rows in groups.items():
        if not rows:
            continue
        def vals(variant, metric):
            return [r[variant][metric] for r in rows]
        def ratio(a,b):
            ratios = [r[a]["raptor_ms"]/r[b]["raptor_ms"] for r in rows
                      if r[a]["raptor_ms"] > 0 and r[b]["raptor_ms"] > 0]
            return statistics.geometric_mean(ratios) if ratios else None
        base, exp = vals("main","raptor_ms"), vals("mhypraptor","raptor_ms")
        result.append({"distance_band":band,"pairs":len(rows),
            "main_median_ms":statistics.median(base),"experimental_median_ms":statistics.median(exp),
            "main_p95_ms":percentile(base,.95),"experimental_p95_ms":percentile(exp,.95),
            "speedup":ratio("main","mhypraptor"),
            "same_binary_speedup":ratio("same-engine-unpartitioned","mhypraptor"),
            "event_ratio":sum(vals("mhypraptor","stop_events_scanned"))/max(1,sum(vals("main","stop_events_scanned"))),
            "unreachable_baseline":sum(r["main"]["journey_count"]==0 for r in rows),
            "parity_mismatches":len({e["route"] for e in errors if e.get("kind") != "query_budget_exhausted" and e["route"] in {p["name"] for p in pairs if p["distance_band"]==band}})})
    return result

def benchmark_random_pairs():
    samples, errors, skipped = [], [], []
    pairs = json.loads((OUT / "station-pairs.json").read_text())
    # One measured execution per variant per pair; rotate all three variants.
    variants = ("main","mhypraptor","same-engine-unpartitioned")
    for i,(pair,request) in enumerate(random_queries()):
        name = pair["name"]
        signatures, pair_samples = {}, []
        try:
            for variant in variants[i%3:]+variants[:i%3]:
                sig,row = query("main" if variant=="main" else "mhypraptor",
                                name,request,1,partition_enabled=variant!="same-engine-unpartitioned")
                signatures[variant] = sig
                row.update(distance_km=pair["distance_km"],distance_band=pair["distance_band"],
                           origin_id=pair["origin"]["id"],destination_id=pair["destination"]["id"])
                pair_samples.append(row)
        except OutsideTransitRegion as error:
            skipped.append({"route":name,"variant":variant,"distance_band":pair["distance_band"],
                            "origin":pair["origin"],"destination":pair["destination"],"error":str(error)})
            dump(OUT / "random-skipped.json", skipped)
        except QueryBudgetExhausted as error:
            # Keep the corpus running, but never report a truncated query
            # as an equivalent journey or a performance sample.
            errors.append({"route": name, "variant": variant, "error": str(error),
                           "kind": "query_budget_exhausted"})
            dump(OUT / "random-parity-errors.json", errors)
        else:
            samples.extend(pair_samples)
            for variant in variants[1:]:
                if signatures[variant] != signatures["main"]:
                    errors.append({"route":name,"variant":variant,
                                   "expected":signatures["main"],"actual":signatures[variant]})
        if i%25==0 or i==len(pairs)-1:
            dump(OUT / "random-samples.json",samples)
            dump(OUT / "random-parity-errors.json",errors)
            dump(OUT / "random-distance-stats.json",random_distance_report(samples,pairs,errors))
            print(f"Random corpus: {i+1}/{len(pairs)} attempted; {len(samples)//3} paired; {len(skipped)} outside region; {len(errors)} mismatches",flush=True)
    dump(OUT / "random-skipped.json", skipped)
    assert samples, "No in-region random station pairs completed"
    stats = random_distance_report(samples,pairs,errors)
    lines = ["## Random station pairs: geographic distance", "",
             f"Attempted {len(pairs)}; completed {len(samples)//3}; skipped {len(skipped)} outside compiled transit regions.", "",
             "| Distance | Pairs | Main median ms | CR median ms | Main p95 ms | CR p95 ms | Speedup | Same binary | Event ratio | Unreachable | Mismatched pairs |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for row in stats:
        lines.append("| {distance_band} | {pairs} | {main_median_ms:.2f} | {experimental_median_ms:.2f} | {main_p95_ms:.2f} | {experimental_p95_ms:.2f} | {speedup:.3f} | {same_binary_speedup:.3f} | {event_ratio:.3f} | {unreachable_baseline} | {parity_mismatches} |".format(**row))
    summary = "\n".join(lines)+"\n"
    print(summary,flush=True)
    with (OUT / "summary.md").open("a") as f:
        f.write("\n"+summary)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"],"a") as f:
            f.write("\n"+summary)
    return errors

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
    pairs = generate_station_pairs(archive, day)
    dump(OUT / "station-pairs.json", pairs)
    dump(manifest, {"station_pairs_sha256": digest(OUT / "station-pairs.json"), "feed": FEED, **snapshot, **osm_inputs,
                    "service_date": day.isoformat(), "first_utc_day": first_day,
                    "days": geometry["days"], "geometry":geometry,
                    "experiment": experiment, "rounds": rounds})


def prepared_inputs(*, shared=False):
    manifest = json.loads((OUT / "inputs.json").read_text())
    experiment = experiment_settings()
    if not shared and manifest.get("experiment") != experiment:
        raise ValueError("prepared experiment settings differ from benchmark")
    for name, field in (("switzerland.zip", "gtfs_sha256"),
                        ("switzerland.osm.pbf", "pbf_sha256"),
                        ("switzerland.checked.osm.pbf", "checked_pbf_sha256"),
                        ("switzerland.boundary", "boundary_sha256"),
                        ("switzerland.geojson", "boundary_geojson_sha256")):
        if digest(WORK / name) != manifest[field]:
            raise ValueError(f"prepared input changed: {name}")
    if digest(OUT / "station-pairs.json") != manifest["station_pairs_sha256"]:
        raise ValueError("prepared station-pair corpus changed")
    source = manifest["osm_source"]
    if (manifest["feed"] != FEED or source not in osm_candidates()
            or OSM_SOURCES.get(source) != (manifest["boundary_url"], manifest["pbf_url"])):
        raise ValueError("prepared inputs do not match the Swiss benchmark")
    rounds = int(os.environ.get("BENCH_ROUNDS", "5"))
    day = date.fromisoformat(manifest["service_date"])
    explicit_day = os.environ.get("BENCH_SERVICE_DATE")
    if rounds != manifest["rounds"] or (explicit_day and day != date.fromisoformat(explicit_day)):
        raise ValueError("prepared input settings differ from benchmark")
    if manifest.get("geometry") != benchmark_geometry():
        raise ValueError("prepared geometry differs from benchmark")
    if shared:
        # Input hashes, service date, rounds, source and geometry were
        # verified above. Only partition/query knobs may vary by matrix job.
        manifest["shared_preparation_experiment"] = manifest["experiment"]
        manifest["experiment"] = experiment
        dump(OUT / "inputs.json", manifest)
    return day, manifest["first_utc_day"], rounds


def build_local_osr(cfg):
    """Extract the prepared PBF once, with no further requests to OSM providers."""
    inputs = json.loads((OUT / "inputs.json").read_text())
    geometry = json.loads((WORK / "switzerland.geojson").read_text())
    if geometry.get("type") != "MultiPolygon":
        raise ValueError("expected converted MultiPolygon boundary")
    OSR.parent.mkdir(parents=True, exist_ok=True)
    # The extractor creates its output directory itself. Use a sibling
    # temporary parent so a failed extraction does not overwrite an existing graph.
    with tempfile.TemporaryDirectory(prefix="swiss-osr-", dir=OSR.parent) as tmp:
        staging = Path(tmp) / "graph"
        cmd = [ROOT / "osr-extract", "--with_platforms=true",
               "-i", WORK / "switzerland.checked.osm.pbf", "-o", staging]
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
    modes.add_argument("--use-shared-inputs", action="store_true",
                       help="verify shared snapshot then bind this matrix job's partition settings")
    args = parser.parse_args()
    if args.prepare_inputs:
        prepare_inputs()
        return
    if not BASE_URL:
        raise ValueError("DATABASE_URL is required")
    for folder in ("temp/gtfs_zip", "temp/gtfs_uncompressed"):
        (ROOT / folder).mkdir(parents=True, exist_ok=True)
    if not (args.use_prepared_inputs or args.use_shared_inputs):
        prepare_inputs()
    day, first_day, rounds = prepared_inputs(shared=args.use_shared_inputs)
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
        # Compile once with the corrected Gentian (the pinned main compiler
        # reverses intermediate arrival/departure slots). The pinned main
        # Edelweiss executable is unchanged and reads the same corrected
        # timetable and routing-index files as HypRAPTOR.
        builds["main"] = compile_mode("main", first_day, gentian_mode="mhypraptor")
        builds["main"]["sizes"] = sizes("main")
        region_config("mhypraptor")
        for path in (WORK / "main").glob("switzerland.*"):
            target = WORK / "mhypraptor" / path.name
            target.unlink(missing_ok=True)
            os.link(path, target)
        sidecar = WORK / "mhypraptor" / "switzerland.mhypraptor.json"
        started = time.perf_counter()
        preprocess_timetable(WORK / "main" / "switzerland.bin", sidecar)
        if os.environ.get("MHYPRAPTOR_PARTITION_ONLY", "0") == "1":
            dump(OUT / "acceptance.json", {"partition_only": True, "partition_seconds": time.perf_counter() - started})
            print("Partition-only experiment completed; no query speedup claimed.", flush=True)
            return
        fill = json.loads(sidecar.read_text())
        fill_stats = {"root": {k: v for k, v in fill["root"].items() if k != "routes"},
                      "root_routes": len(fill["root"]["routes"]),
                      "levels": [{"cells": level["cell_count"], "core_cells": int(level.get("core_cell") is not None),
                                  "core_routes": len(level["fill"][level["core_cell"]]["routes"]) if level.get("core_cell") is not None else 0,
                                  "complete_cells": sum(f["complete"] for f in level["fill"]),
                                  "structural_cells": sum(f["structural_coverage"] for f in level["fill"]),
                                  "covered_cells": sum(f["complete"] or f["structural_coverage"] for f in level["fill"]),
                                  "retained_routes": sum(len(f["routes"]) for f in level["fill"]),
                                  "witnessed_routes": sum(f["witnessed_routes"] for f in level["fill"]),
                                  "sources_completed": sum(f["sources_completed"] for f in level["fill"]),
                                  "cutstops": sum(f["cutstops"] for f in level["fill"]),
                                  "anchors": sum(f["anchors"] for f in level["fill"]),
                                  "compressed_groups": sum(len(e["groups"]) for f in level["fill"] for e in f["events"]),
                                  "retained_trip_events": sum(len(g["positions"])*len(g["transports"]) for f in level["fill"] for e in f["events"] for g in e["groups"]),
                                  "retained_service_stop_events": sum(len(g["positions"])*sum(word.bit_count() for word in mask) for f in level["fill"] for e in f["events"] for g in e["groups"] for mask in g["service_days"])} for level in fill["levels"]]}
        dump(OUT / "fill-in-stats.json", fill_stats)
        print("Fill-in preprocessing: " + json.dumps(fill_stats), flush=True)
        n_routes = len(fill["levels"][-1]["cells"])
        if all(level["retained_routes"] == n_routes for level in fill_stats["levels"]) and fill_stats["root_routes"] == n_routes:
            print("WARNING: fill-in retained the full network at every level; no route pruning is possible in this run.", flush=True)
        builds["mhypraptor"] = {**builds["main"],
            "partition_seconds": time.perf_counter() - started,
            "partition_bytes": sidecar.stat().st_size + sidecar.with_suffix(".bin").stat().st_size,
            "sizes": sizes("mhypraptor")}
        dump(OUT / "builds-and-sizes.json", builds)
        assert all(level["covered_cells"] + level["core_cells"] == level["cells"] for level in fill_stats["levels"]), (
            "Uncertified fill-in; refusing to benchmark full-cell fallback. See fill-in-stats.json."
        )
        if any(level["structural_cells"] for level in fill_stats["levels"]):
            print("NOTICE: certified structural fill used for unfinished profile cells; this is a hybrid experiment, not a completed temporal HypRAPTOR-cr build.", flush=True)
        if os.environ.get("MHYPRAPTOR_REQUIRE_TEMPORAL_FILL", "0") == "1":
            assert all(level["complete_cells"] + level["core_cells"] == level["cells"] for level in fill_stats["levels"]), (
                "Strict temporal HypRAPTOR-cr experiment: profile refinement incomplete."
            )
        for mode in VARIANTS:
            assert digest(WORK / mode / "switzerland.bin") == digest(WORK / "main" / "switzerland.bin")
        dump(OUT / "builds-and-sizes.json", builds)
        rows = []
        ablation = []
        route_mask_control = []
        parity_errors = []
        expected = {}
        for name, request in queries(day):
            baseline = None
            # Rotate execution order each repetition to reduce systematic
            # cache/thermal advantage. Round zero is excluded from timing.
            for iteration in range(rounds + 1):
                order = VARIANTS[iteration % len(VARIANTS):] + VARIANTS[:iteration % len(VARIANTS)]
                for mode in order:
                    signature, sample = query(mode, name, request, iteration)
                    if baseline is None:
                        baseline = signature
                    if signature != baseline:
                        parity_errors.append({"route": name, "variant": mode, "round": iteration,
                                              "expected": baseline, "actual": signature})
                    if iteration:
                        rows.append(sample)
                    dump(OUT / "samples.json", rows)
                # Same executable, same timetable, no HypRAPTOR sidecar.
                # Keep these samples separate from the pinned main comparison.
                sig, sample = query("mhypraptor", name, request, iteration, partition_enabled=False)
                if sig != baseline:
                    parity_errors.append({"route": name, "variant": sample["variant"], "round": iteration,
                                          "expected": baseline, "actual": sig})
                if iteration:
                    ablation.append(sample)
                dump(OUT / "same-engine-unpartitioned.json", ablation)
                sig, sample = query("mhypraptor", name, request, iteration,
                                    query_mode="retained-routes")
                if sig != baseline:
                    parity_errors.append({"route": name, "variant": sample["variant"], "round": iteration,
                                          "expected": baseline, "actual": sig})
                if iteration:
                    route_mask_control.append(sample)
                dump(OUT / "same-engine-retained-routes.json", route_mask_control)
            expected[name] = baseline
        report(rows, builds, parity_errors)
        summary_path = OUT / "summary.md"
        if summary_path.exists():
            with summary_path.open("a") as summary:
                summary.write("\nFill-in certification: " + json.dumps(fill_stats["levels"]) + "\n")
        names = sorted({r["route"] for r in rows})
        def med(name, variant, metric):
            return statistics.median(r[metric] for r in rows if r["route"] == name and r["variant"] == variant)
        speedup = statistics.geometric_mean(med(n, "main", "raptor_ms") / med(n, "mhypraptor", "raptor_ms") for n in names)
        event_ratio = sum(med(n, "mhypraptor", "stop_events_scanned") for n in names) / max(1, sum(med(n, "main", "stop_events_scanned") for n in names))
        control_speedup = statistics.geometric_mean(
            statistics.median(r["raptor_ms"] for r in ablation if r["route"] == n)
            / med(n, "mhypraptor", "raptor_ms") for n in names)
        control_events = sum(med(n, "mhypraptor", "stop_events_scanned") for n in names) / max(1, sum(
            statistics.median(r["stop_events_scanned"] for r in ablation if r["route"] == n) for n in names))
        route_mask_speedup = statistics.geometric_mean(
            statistics.median(r["raptor_ms"] for r in ablation if r["route"] == n)
            / statistics.median(r["raptor_ms"] for r in route_mask_control if r["route"] == n)
            for n in names)
        route_mask_events = sum(statistics.median(r["stop_events_scanned"] for r in route_mask_control if r["route"] == n)
                                for n in names) / max(1, sum(
            statistics.median(r["stop_events_scanned"] for r in ablation if r["route"] == n) for n in names))
        route_mask_lines = ["## Same-engine original FIFO kernel with retained-route mask", "",
                            f"Geometric RAPTOR speedup vs unpartitioned: {route_mask_speedup:.3f}x; event ratio: {route_mask_events:.3f}", "",
                            "| Route | Unpartitioned median ms | Route mask median ms | CR median ms |",
                            "|---|---:|---:|---:|"]
        for name in names:
            a = statistics.median(r["raptor_ms"] for r in ablation if r["route"] == name)
            b = statistics.median(r["raptor_ms"] for r in route_mask_control if r["route"] == name)
            route_mask_lines.append(f"| {name} | {a:.3f} | {b:.3f} | {med(name,'mhypraptor','raptor_ms'):.3f} |")
        route_mask_summary = "\n".join(route_mask_lines)+"\n"
        print(route_mask_summary, flush=True)
        with (OUT / "summary.md").open("a") as summary:
            summary.write("\n"+route_mask_summary)
        if os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                summary.write("\n"+route_mask_summary)
        activation = ["| Route | Active cells / total | Restricted routes | Groups scanned / considered |",
                      "|---|---:|---:|---:|"]
        for name in names:
            samples = [r for r in rows if r["route"] == name and r["variant"] == "mhypraptor"]
            a=samples[0]
            activation.append(f"| {name} | {a['active_cells']}/{a['total_cells']} | {a['restricted_routes']} | {a['groups_scanned']}/{a['groups_considered']} |")
        costs=["| Route | Main/CR scan ms | Main/CR walk ms | CR marking ms | Main/CR footpath edges | Main/CR lookup probes | CR compressed stops | Source/target cells | Expanded routes |",
               "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for name in names:
            a=next(r for r in rows if r["route"]==name and r["variant"]=="mhypraptor")
            costs.append(f"| {name} | {med(name,'main','route_scan_ms'):.2f}/{med(name,'mhypraptor','route_scan_ms'):.2f} | {med(name,'main','walking_ms'):.2f}/{med(name,'mhypraptor','walking_ms'):.2f} | {med(name,'mhypraptor','route_mark_ms'):.2f} | {med(name,'main','footpath_edges_examined'):.0f}/{med(name,'mhypraptor','footpath_edges_examined'):.0f} | {med(name,'main','transport_lookup_probes'):.0f}/{med(name,'mhypraptor','transport_lookup_probes'):.0f} | {a['compressed_stop_events']} | {a['source_cells']}/{a['target_cells']} | {a['expanded_routes']} |")
        walks=["| Route | Footpaths examined | No eligible next ride | Pruned during PONG |",
               "|---|---:|---:|---:|"]
        for name in names:
            walks.append(f"| {name} | {med(name,'mhypraptor','footpath_edges_examined'):.0f} | {med(name,'mhypraptor','footpaths_no_boarding'):.0f} | {med(name,'mhypraptor','footpaths_pruned'):.0f} |")
        diagnostics = "\n".join(activation+[""]+costs+[""]+walks) + f"\n\nSame-binary partition speedup: {control_speedup:.3f}x; event ratio: {control_events:.3f}\n"
        print(diagnostics, flush=True)
        with (OUT / "summary.md").open("a") as summary:
            summary.write("\n" + diagnostics)
        if os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                summary.write("\n" + diagnostics)
        case = os.environ.get("BENCH_EXPERIMENT_CASE", "custom")
        control_case = case == "A-original"
        print(f"Acceptance {case}: RAPTOR geometric speedup {speedup:.3f}x; stop-event scan ratio {event_ratio:.3f}", flush=True)
        dump(OUT / "acceptance.json", {"speedup": speedup, "event_ratio": event_ratio,
            "same_binary_speedup": control_speedup, "same_binary_event_ratio": control_events,
            "route_mask_speedup": route_mask_speedup, "route_mask_event_ratio": route_mask_events,
            "case": case, "query_mode": os.environ.get("BENCH_QUERY_MODE","cr"),
            "native_stop_events": sum(r["native_stop_events"] for r in rows if r["variant"]=="mhypraptor"),
            "parity_mismatches": len(parity_errors), "passed": not parity_errors and (control_case or (event_ratio < .95 and speedup >= 1.05 and control_speedup > 1.0))})
        # Collect diagnostics even when a measured performance gate fails.
        # Never include diagnostic timing in the acceptance measurements.
        diagnostic_errors = []
        if os.environ.get("BENCH_QUERY_DIAGNOSTICS", "0") == "1":
            diagnostic_errors = diagnostic_queries(day, fill["levels"][-1]["cells"], expected)
        random_errors = benchmark_random_pairs()
        # Record the final correctness gate AFTER random and diagnostic runs.
        # A failed experimental variant must still publish its measurements.
        random_rows = json.loads((OUT / "random-samples.json").read_text())
        paired = {}
        for row in random_rows:
            paired.setdefault(row["route"], {})[row["variant"]] = row
        paired = [v for v in paired.values()
                  if all(k in v for k in ("main","mhypraptor","same-engine-unpartitioned"))]
        long_pairs = [v for v in paired if v["main"]["distance_km"] >= 20]
        short_pairs = [v for v in paired if v["main"]["distance_km"] < 20]
        def scan_ratio(group):
            if not group:
                return None
            return sum(v["mhypraptor"]["stop_events_scanned"] for v in group) / max(
                1, sum(v["same-engine-unpartitioned"]["stop_events_scanned"] for v in group))
        def p95_ratio(group):
            if not group:
                return None
            return percentile([v["mhypraptor"]["raptor_ms"] for v in group], .95) / max(
                1e-9, percentile([v["same-engine-unpartitioned"]["raptor_ms"] for v in group], .95))
        long_events = scan_ratio(long_pairs)
        short_p95, all_p95 = p95_ratio(short_pairs), p95_ratio(paired)
        # Allow 5% latency noise on fresh CI runners; preserve the raw ratios
        # for human review. These are additional merge-candidate criteria.
        distance_gate = (long_events is not None and long_events <= .85
                         and short_p95 is not None and short_p95 <= 1.05
                         and all_p95 is not None and all_p95 <= 1.05)
        acceptance = json.loads((OUT / "acceptance.json").read_text())
        correct = not (parity_errors or random_errors or diagnostic_errors)
        random_budget_failures = sum(e.get("kind") == "query_budget_exhausted" for e in random_errors)
        acceptance.update(random_pairs=len(paired),
                          random_parity_mismatches=len(random_errors)-random_budget_failures,
                          random_query_budget_failures=random_budget_failures,
                          diagnostic_mismatches=len(diagnostic_errors), medium_long_event_ratio=long_events,
                          short_p95_ratio=short_p95, all_p95_ratio=all_p95, distance_gate=distance_gate,
                          passed=correct and (control_case or acceptance["passed"]),
                          merge_candidate=correct and not control_case and acceptance["passed"] and distance_gate)
        dump(OUT / "acceptance.json", acceptance)
        print("Final HypRAPTOR acceptance: " + json.dumps(acceptance), flush=True)
        assert not diagnostic_errors, "detailed diagnostic passes failed; inspect diagnostic-errors.json"
        assert not random_errors, "Random station-pair parity or query budget failed; inspect artifact"
        assert not parity_errors, "RAPTOR Pareto parity failed; inspect artifact"
        # A is the unpartitioned control; it should not be required to prune.
        if not control_case:
            assert event_ratio < 0.95, "HypRAPTOR did not reduce actual stop-event scans by 5%"
            assert speedup >= 1.05 and control_speedup > 1.0, "HypRAPTOR failed the speedup gates"
    finally:
        server.terminate()
        server.wait(timeout=10)
        server_log.close()

if __name__ == "__main__":
    main()
