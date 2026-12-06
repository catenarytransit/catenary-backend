#!/usr/bin/env python3
"""UK raw-v1 versus packed-v2 routing index benchmark, using identical V6 data."""
from bisect import bisect_left, bisect_right
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import csv
from datetime import date, datetime, timedelta
import gzip
import io
import json
import math
import os
from pathlib import Path
import random
import re
import shutil
import statistics
import subprocess
import sys
import time
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from swiss_raptor_compression import (
    ROOT, OUT, BIN, MAIN_BIN, BASE_URL, run, sql, download, dump, digest,
    validate_gtfs, geojson_from_poly, TIMING_FIELDS, percentile,
)

WORK = ROOT / "temp/uk-raptor"
ATLAS = ROOT / "catenary-atlas"
ATLAS_FEED = Path("feeds/dft.gov.uk.dmfr.json")
RELEASE = "https://api.github.com/repos/catenarytransit/gtfs-gb-splitter/releases/tags/latest"
ASSET_ROOT = "https://github.com/catenarytransit/gtfs-gb-splitter/releases/download/latest/"
PBF = "https://data.bbbike.org/osm/pbf/region/europe/united-kingdom.osm.pbf"
BOUNDARY = "https://download.geofabrik.de/europe/united-kingdom.poly"
OSR_ROOT = ROOT / "temp/osr-data"
REGION = "united-kingdom"
OSR = OSR_ROOT / "regions" / REGION
MODES = ("main", "packed")
BINS = ((1, 3), (3, 10), (10, 30), (30, 100), (100, 300))
QUERY_COUNT = 1000
WARMUPS = 20


def release_manifest():
    request = Request(RELEASE, headers={"Accept": "application/vnd.github+json",
                                        "User-Agent": "catenary-uk-compression-benchmark"})
    with urlopen(request, timeout=90) as response:
        return json.load(response)


def atlas_static(document):
    entries = sorted((f for f in document["feeds"] if f["spec"] == "gtfs"),
                     key=lambda f: f["id"])
    if not entries or len({f["id"] for f in entries}) != len(entries):
        raise ValueError("missing or duplicate static feed IDs")
    for f in entries:
        if not re.fullmatch(r"f-bus~dft~gov~uk~[a-z0-9~_-]+", f["id"]):
            raise ValueError(f"unexpected UK feed ID: {f['id']}")
        url = f["urls"]["static_current"]
        if not url.startswith(ASSET_ROOT) or not re.fullmatch(
                r"[a-zA-Z0-9_-]+\.zip", url.removeprefix(ASSET_ROOT)):
            raise ValueError(f"unexpected UK GTFS URL: {url}")
    return entries


def snapshot(document, release, folder):
    """Verify each snapshot against the same published release manifest."""
    assets = {a["name"]: a for a in release["assets"]}
    entries = atlas_static(document)
    folder.mkdir(parents=True, exist_ok=True)

    def fetch(f):
        url = f["urls"]["static_current"]
        asset = assets[url.rsplit("/", 1)[1]]
        expected = asset.get("digest", "")
        if not expected or not re.fullmatch(r"sha256:[0-9a-f]{64}", expected):
            raise ValueError(f"missing SHA256 for {f['id']}")
        target = folder / (f["id"] + ".zip")
        part = target.with_suffix(".zip.part")
        try:
            download(url, part)
            sha = digest(part)
            if sha != expected[7:] or part.stat().st_size != asset["size"]:
                raise ValueError(f"release asset changed or corrupt: {f['id']}")
            validate_gtfs(part)
            part.replace(target)
        finally:
            part.unlink(missing_ok=True)
        print(f"Verified {f['id']}: {asset['size']:,} bytes", flush=True)
        return {"feed_id": f["id"], "url": url, "asset_id": asset["id"],
                "bytes": asset["size"], "sha256": sha}

    with ThreadPoolExecutor(max_workers=4) as pool:
        return list(pool.map(fetch, entries))


def config(feed_ids):
    cfg = WORK / "catenaryconfig.toml"
    cfg.write_text(f"""[maple]
transitland = "{ATLAS}"
use_girolle = false
no_elastic = true
delete_before_ingest = false
threads_gtfs = 2
force_ingest_all = true
bypass_temp_delete = false
gtfs_zip_temp = "{ROOT / 'temp/gtfs_zip'}"
gtfs_uncompressed_temp = "{ROOT / 'temp/gtfs_uncompressed'}"
only_feed_ids = {json.dumps(feed_ids)}

[postgres]
database_url = "{BASE_URL}"
max_connections = 16

[osm_manager]
data_dir = "{OSR_ROOT}"
temp_dir = "{WORK / 'osr-working'}"
osr_extract = "{ROOT / 'osr-extract'}"
regions = ["europe/united-kingdom"]
""")
    # Maple reads its config from the repository root, as in the Swiss job.
    shutil.copyfile(cfg, ROOT / "catenaryconfig.toml")
    return cfg


def region_config(mode):
    folder = WORK / mode
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "regions.toml"
    path.write_text(f"""schema_version = 1
data_dir = "{folder}"
[[regions]]
id = "{REGION}"
name = "UK RAPTOR compression benchmark"
geojson = ["{WORK / 'uk.geojson'}"]
""")
    return path


def env_for(mode):
    return dict(os.environ, DATABASE_URL=BASE_URL,
                GENTIAN_BENCH_PACKED_OFFSETS="1" if mode == "packed" else "0",
                MAPLE_SYRUP_V2_CONFIG=str(MAIN_BIN / "maple_syrup_v2.toml"))


def disk(label):
    with (OUT / "disk-usage.log").open("a") as f:
        print(label, file=f)
        subprocess.run(["df", "-h", str(ROOT)], stdout=f, check=True)


def build_osr(cfg):
    # The historical manager only accepts Geofabrik PBF URLs. Use its matched
    # extractor directly for the requested BBBike file, then register the graph
    # and use its normal fingerprint command. Geofabrik provides geometry only.
    download(BOUNDARY, WORK / "uk.poly")
    geojson_from_poly(WORK / "uk.poly", WORK / "uk.geojson")
    geometry = json.loads((WORK / "uk.geojson").read_text())
    pbf = WORK / "uk.osm.pbf"
    run(["wget", "--tries=8", "--timeout=600", "--continue",
         "--retry-connrefused", "--output-document", pbf, PBF], "pbf-download.log",
        timeout=7200)
    pbf_info = {"url": PBF, "bytes": pbf.stat().st_size, "sha256": digest(pbf),
                "boundary_url": BOUNDARY, "boundary_sha256": digest(WORK / "uk.geojson")}
    dump(OUT / "osm-input.json", pbf_info)
    OSR.parent.mkdir(parents=True, exist_ok=True)
    run([ROOT / "osr-extract", "--with_platforms=true", "-i", pbf, "-o", OSR],
        "osr-extract.log", timeout=10800)
    assert (OSR / "routing.bin").stat().st_size > 0
    dump(OSR / "boundary.geojson", geometry)
    dump(OSR_ROOT / "regions.geojson", {"type": "FeatureCollection", "features": [{
        "type": "Feature", "geometry": geometry, "properties": {
            "id": REGION, "directory": "regions/" + REGION, "pbf_url": PBF,
            "revision": "sha256:" + pbf_info["sha256"], "boundary_url": BOUNDARY}}]})
    run([ROOT / "src/osm_manager/target/release/osm_manager", "--config", cfg,
         "fingerprint"], "osr-fingerprint.log", timeout=3600)
    assert (OSR / "graph-identity.json").is_file()
    dump(OUT / "osr-sizes.json", {p.name: p.stat().st_size
                                 for p in OSR.iterdir() if p.is_file()})
    pbf.unlink()
    disk("after OSR extraction")


def ingest(cfg, feed_ids, folder):
    run(["diesel", "migration", "run"], "migration.log", env=env_for("main"))
    server_log = (OUT / "snapshot-server.log").open("w")
    server = subprocess.Popen([sys.executable, "-m", "http.server", "8765",
                               "--bind", "127.0.0.1", "--directory", str(folder)],
                              stdout=server_log, stderr=subprocess.STDOUT)
    try:
        for _ in range(100):
            if server.poll() is not None:
                raise RuntimeError("GTFS snapshot server stopped")
            try:
                with urlopen("http://127.0.0.1:8765/", timeout=1):
                    break
            except OSError:
                time.sleep(.2)
        else:
            raise RuntimeError("GTFS snapshot server did not start")
        path = ATLAS / ATLAS_FEED
        document = json.loads(path.read_text())
        for entry in atlas_static(document):
            entry["urls"]["static_current"] = (
                "http://127.0.0.1:8765/" + entry["id"] + ".zip")
        dump(path, document)
        start = time.perf_counter()
        run([MAIN_BIN / "maple"], "main-maple.log", env=env_for("main"), timeout=14400)
        ingest_seconds = time.perf_counter() - start
    finally:
        server.terminate()
        server.wait(timeout=15)
        server_log.close()
    actual = set(sql(BASE_URL, """SELECT DISTINCT onestop_feed_id FROM gtfs.ingested_static
        WHERE production AND ingestion_successfully_finished AND NOT deleted""").splitlines())
    if actual != set(feed_ids):
        raise RuntimeError(f"feed coverage mismatch: missing={sorted(set(feed_ids)-actual)}, "
                           f"unexpected={sorted(actual-set(feed_ids))}")
    counts = {}
    for table in ("itinerary_pattern", "maple_v2_structure", "maple_v2_trip_major",
                  "maple_v2_stop_unified", "trips_compressed", "stops"):
        counts[table] = int(sql(BASE_URL, f"SELECT count(*) FROM gtfs.{table}"))
    assert counts["maple_v2_trip_major"] > 0 and counts["maple_v2_stop_unified"] > 0
    assert counts["trips_compressed"] > 0 and counts["stops"] > 0
    counts["database_bytes"] = int(sql(BASE_URL, "SELECT pg_database_size(current_database())"))
    counts["ingest_seconds"] = ingest_seconds
    counts["feeds"] = sorted(actual)
    dump(OUT / "shared-database.json", counts)
    run(["psql", BASE_URL, "-v", "ON_ERROR_STOP=1", "-c", "ANALYZE"], "analyze.log")
    # Both formats share this database; the GTFS ZIPs are no longer needed.
    shutil.rmtree(folder)
    for path in (ROOT / "temp/gtfs_zip", ROOT / "temp/gtfs_uncompressed"):
        shutil.rmtree(path, ignore_errors=True)
    disk("after GTFS ingest and temporary file cleanup")
    return counts


def binary_sizes(mode):
    files = {p.name: p.stat().st_size for p in sorted((WORK / mode).glob(REGION + ".*"))
             if p.is_file()}
    assert files[REGION + ".bin"] > 0 and files[REGION + ".routing-index.bin"] > 0
    files["total_binary_bytes"] = sum(v for k, v in files.items() if k.endswith(".bin"))
    return files


def build_formats(cfg, feed_ids, first_day, counts):
    main_rc = region_config("main")
    packed_rc = region_config("packed")
    main_tt = main_rc.parent / (REGION + ".bin")
    packed_tt = packed_rc.parent / main_tt.name
    start = time.perf_counter()
    raw = subprocess.check_output([MAIN_BIN / "gentian", "--region", REGION,
                                   "--regions-config", main_rc, "--list-chateaux"],
                                  env=env_for("main"), text=True)
    selection = json.loads(raw)
    dump(OUT / "selection.json", selection)
    assert {s["onestop_feed_id"] for s in selection["sources"]} == set(feed_ids)
    run([MAIN_BIN / "gentian", "--region", REGION, "--regions-config", main_rc,
         "--first-utc-day", first_day, "--day-count", "35", "--osr-dir", OSR,
         "--max-seconds", "900", "--candidate-meters", "1200",
         "--schedule-memory-mib", "128", "--scratch-dir", WORK / "scratch",
         "--build", "--output", main_tt], "main-gentian.log", env=env_for("main"),
        timeout=14400)
    compile_seconds = time.perf_counter() - start
    info = json.loads(subprocess.check_output([MAIN_BIN / "gentian",
                                             "--inspect-timetable", main_tt], text=True))
    assert info["route_count"] > 0
    assert {s["feed_id"] for s in info["sources"]} == set(feed_ids)
    dump(OUT / "timetable.json", info)
    # Share immutable timetable and every non-index companion byte-for-byte.
    # Rebuild only the experimental routing-index sidecar, on the same inode.
    for file in main_rc.parent.glob(REGION + ".*"):
        if file.is_file() and file.name != REGION + ".routing-index.bin":
            os.link(file, packed_rc.parent / file.name)
    assert os.path.samefile(main_tt, packed_tt)
    start = time.perf_counter()
    run([BIN / "gentian", "--precompute-routing-index", packed_tt],
        "packed-gentian.log", env=env_for("packed"), timeout=7200)
    packed_seconds = time.perf_counter() - start
    log = (OUT / "packed-gentian.log").read_text()
    m = re.search(r"packed_chains=(\d+) raw_event_words=(\d+) stored_event_words=(\d+)", log)
    assert m and int(m[1]) > 0 and int(m[3]) < int(m[2]), log[-3000:]
    builds = {"main": {"sizes": binary_sizes("main"), "gentian_seconds": compile_seconds},
              "packed": {"sizes": binary_sizes("packed"), "index_build_seconds": packed_seconds,
                         "packed_chains": int(m[1]), "raw_event_words": int(m[2]),
                         "stored_event_words": int(m[3])},
              "shared_database": counts, "shared_timetable_sha256": digest(main_tt)}
    dump(OUT / "builds-and-sizes.json", builds)
    disk("after both routing indexes")
    return builds


def distance_km(a, b):
    p, q = math.radians(a[0]), math.radians(b[0])
    dlat = q - p
    dlon = math.radians(b[1] - a[1])
    h = math.sin(dlat / 2)**2 + math.cos(p)*math.cos(q)*math.sin(dlon / 2)**2
    return 12742 * math.asin(math.sqrt(min(1, h)))


def make_queries(coords, day, seed, count=QUERY_COUNT, bins=BINS):
    """Deterministic, distance-stratified, unique directed pairs of served stops."""
    coords = sorted(set(coords))
    if len(coords) < 2 or count % len(bins):
        raise ValueError("insufficient stops or invalid query count")
    rng = random.Random(seed)
    seen = set()
    output = []
    for lo, hi in bins:
        needed = count // len(bins)
        made = 0
        for _ in range(max(10000, needed * 2000)):
            if made == needed:
                break
            a = rng.choice(coords)
            # Latitude window is a conservative filter; exact haversine decides.
            span = hi / 110
            i = bisect_left(coords, (a[0] - span, -180.0))
            j = bisect_right(coords, (a[0] + span, 180.0))
            b = coords[rng.randrange(i, j)]
            if a == b or (a, b) in seen:
                continue
            km = distance_km(a, b)
            if not lo <= km < hi:
                continue
            seen.add((a, b))
            minute = rng.randrange(7 * 60, 19 * 60)
            stamp = int(datetime(day.year, day.month, day.day, minute // 60, minute % 60,
                                 tzinfo=ZoneInfo("Europe/London")).timestamp())
            output.append({"distance_km": round(km, 6), "distance_bin": f"{lo}-{hi}",
                           "request": {"from": {"lat": a[0], "lon": a[1]},
                                       "to": {"lat": b[0], "lon": b[1]},
                                       "departure_unix_seconds": stamp, "access": [],
                                       "egress": [], "direct_walk_seconds": None}})
            made += 1
        if made != needed:
            raise RuntimeError(f"only sampled {made}/{needed} pairs in {lo}-{hi} km")
    rng.shuffle(output)
    for index, query in enumerate(output):
        query["id"] = f"uk-{index:04d}"
    assert len(output) == count
    return output


def query_set(day, seed):
    geometry = json.dumps(json.loads((WORK / "uk.geojson").read_text()),
                          separators=(",", ":")).replace("'", "''")
    raw = sql(BASE_URL, f"""COPY (
        SELECT DISTINCT round(ST_Y(point)::numeric, 6), round(ST_X(point)::numeric, 6)
        FROM gtfs.stops WHERE point IS NOT NULL AND location_type = 0
          AND allowed_spatial_query AND cardinality(routes) > 0
          AND ST_Intersects(point, ST_SetSRID(ST_GeomFromGeoJSON('{geometry}'),4326))
    ) TO STDOUT WITH CSV""")
    coords = [(float(lat), float(lon)) for lat, lon in csv.reader(io.StringIO(raw))]
    result = make_queries(coords, day, seed)
    dump(OUT / "queries.json", result)
    dump(OUT / "query-set-info.json", {"seed": seed, "stop_coordinates": len(coords),
         "count": len(result), "sha256": digest(OUT / "queries.json"),
         "bins_km": BINS, "service_date": day.isoformat()})
    return result


@contextmanager
def edelweiss(mode, cfg):
    binary = MAIN_BIN / "edelweiss" if mode == "main" else BIN / "edelweiss"
    log_path = OUT / f"{mode}-edelweiss.log"
    address = "127.0.0.1:40428"
    with log_path.open("w") as log:
        started = time.perf_counter()
        process = subprocess.Popen([binary, "--regions-config", region_config(mode),
                                    "--catenary-config", cfg, "--database-url", BASE_URL,
                                    "--listen", address], env=env_for(mode),
                                   stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 900
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"{mode} server exited: see {log_path}")
                try:
                    with urlopen("http://" + address + "/health", timeout=2):
                        break
                except OSError:
                    time.sleep(.5)
            else:
                raise RuntimeError(f"{mode} server failed to become ready")
            content = log_path.read_text(errors="replace")
            assert "precompiled routing index mapped" in content
            if mode == "packed":
                m = re.search(r"mapped packed_chains=(\d+)", content)
                assert m and int(m[1]) > 0
            dump(OUT / f"{mode}-startup.json", {"seconds": time.perf_counter() - started})
            yield "http://" + address + "/v1/route", process
        finally:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def measured_query(url, q):
    req = Request(url, data=json.dumps(q["request"]).encode(),
                  headers={"Content-Type": "application/json"}, method="POST")
    start = time.perf_counter_ns()
    try:
        with urlopen(req, timeout=120) as response:
            body = json.load(response)
        wall = (time.perf_counter_ns() - start) / 1e6
        timings = body["debugOutput"]["timings"]
        for key in TIMING_FIELDS:
            v = timings[key]
            if not isinstance(v, (float, int)) or not math.isfinite(v) or v < 0:
                raise ValueError(f"invalid timing: {key}")
        itineraries = body["itineraries"]
        signature = sorted({(i["startTime"], i["endTime"], i["transfers"])
                            for i in itineraries})
        return {"id": q["id"], "distance_bin": q["distance_bin"], "status": "ok",
                "journey_count": len(itineraries), "signature": signature,
                "http_wall_ms": wall, **timings}, body
    except (OSError, ValueError, KeyError, TypeError) as error:
        return {"id": q["id"], "distance_bin": q["distance_bin"], "status": "error",
                "error": str(error), "http_wall_ms": (time.perf_counter_ns()-start)/1e6}, None


def run_queries(mode, cfg, queries):
    rows = []
    with edelweiss(mode, cfg) as (url, process):
        # Use the same fixed warmups and measured query order on both processes.
        for q in queries[:WARMUPS]:
            row, _ = measured_query(url, q)
            if row["status"] != "ok":
                raise RuntimeError(f"{mode} warmup failed: {row}")
        with (OUT / f"{mode}-samples.jsonl").open("w") as samples, \
                gzip.open(OUT / f"{mode}-responses.jsonl.gz", "wt", encoding="utf-8") as responses:
            for index, q in enumerate(queries, 1):
                if process.poll() is not None:
                    raise RuntimeError(f"{mode} server stopped after {index-1} queries")
                row, body = measured_query(url, q)
                rows.append(row)
                samples.write(json.dumps(row) + "\n")
                samples.flush()
                responses.write(json.dumps({"id": q["id"], "response": body}) + "\n")
                if index % 25 == 0:
                    responses.flush()
                    print(f"{mode}: {index}/{len(queries)} measured queries", flush=True)
    assert len(rows) == QUERY_COUNT
    return rows


def report(builds, results, queries):
    m, p = (builds[mode]["sizes"] for mode in MODES)
    lines = ["## UK RAPTOR compression benchmark", "",
             "One shared Maple v2 database, V6 timetable, OSR graph, service horizon and fixed query set.",
             "Only the routing-index format changes. Sizes below are logical on-disk bytes.",
             "", "| Metric | Main | Packed | Bytes saved | Reduction | Main / packed |",
             "|---|---:|---:|---:|---:|---:|"]
    for key in (REGION+".bin", REGION+".routing-index.bin", "total_binary_bytes"):
        a, b = m[key], p[key]
        lines.append(f"| {key} | {a:,} | {b:,} | {a-b:,} | {(1-b/a)*100:.3f}% | {a/b:.3f}x |")
    lines.extend(["", f"Shared database: {builds['shared_database']['database_bytes']:,} bytes.",
                  f"Packed chains: {builds['packed']['packed_chains']:,}; event words "
                  f"{builds['packed']['raw_event_words']:,} -> {builds['packed']['stored_event_words']:,}.",
                  f"Shared Gentian build: {builds['main']['gentian_seconds']:.1f}s; "
                  f"packed sidecar generation: {builds['packed']['index_build_seconds']:.1f}s.",
                  ""])
    if results is not None:
        a, b = (results[mode] for mode in MODES)
        assert [r["id"] for r in a] == [r["id"] for r in b] == [q["id"] for q in queries]
        failures = []
        mismatches = []
        paired = []
        for x, y in zip(a, b):
            if x["status"] != "ok" or y["status"] != "ok":
                failures.append({"main": x, "packed": y})
                continue
            if x["signature"] != y["signature"]:
                mismatches.append({"main": x, "packed": y})
            paired.append((x, y))
        dump(OUT / "query-errors.json", failures)
        dump(OUT / "parity-errors.json", mismatches)
        both_empty = sum(x["journey_count"] == y["journey_count"] == 0 for x,y in paired)
        transit = [(x,y) for x,y in paired if x["journey_count"] and y["journey_count"]]
        lines.extend([f"Measured pairs: {len(a)}; completed on both: {len(paired)}; "
                      f"both have transit: {len(transit)}; both empty: {both_empty}; "
                      f"request errors: {len(failures)}; Pareto mismatches: {len(mismatches)}.",
                      "", "RAPTOR timings exclude startup, OSR and response rendering. "
                      "HTTP wall time excludes startup and is reported separately. "
                      "Matched successful pairs only; no-journey pairs are separately counted.",
                      "", "| Distance (km) | Pairs | Both transit | Main RAPTOR median / p95 ms | "
                      "Packed RAPTOR median / p95 ms | Paired geometric speedup | "
                      "Main / packed query median ms | Main / packed HTTP median ms |",
                      "|---|---:|---:|---:|---:|---:|---:|---:|"])
        groups = [("All", paired), ("Transit only", transit)]
        groups += [(f"{lo}-{hi}", [(x,y) for x,y in paired
                                    if x["distance_bin"] == f"{lo}-{hi}"]) for lo,hi in BINS]
        for name, pairs in groups:
            if not pairs:
                lines.append(f"| {name} | 0 | 0 | - | - | - | - | - |")
                continue
            x, y = zip(*pairs)
            ax, by = ([r["raptor_ms"] for r in s] for s in (x,y))
            ratios = [i/j for i,j in zip(ax,by) if i > 0 and j > 0]
            speed = f"{statistics.geometric_mean(ratios):.3f}x" if ratios else "-"
            both = sum(i["journey_count"] > 0 and j["journey_count"] > 0 for i,j in pairs)
            def med(s, key):
                return statistics.median(r[key] for r in s)
            lines.append(f"| {name} | {len(pairs)} | {both} | "
                         f"{statistics.median(ax):.3f} / {percentile(ax,.95):.3f} | "
                         f"{statistics.median(by):.3f} / {percentile(by,.95):.3f} | {speed} | "
                         f"{med(x,'query_total_ms'):.3f} / {med(y,'query_total_ms'):.3f} | "
                         f"{med(x,'http_wall_ms'):.3f} / {med(y,'http_wall_ms'):.3f} |")
        dump(OUT / "results.json", {"paired": len(paired), "both_empty": both_empty,
             "both_transit": len(transit), "request_errors": len(failures),
             "pareto_mismatches": len(mismatches)})
    else:
        lines.append("Query benchmark pending; size results are available even if routing fails.")
    summary = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(summary)
    print(summary, flush=True)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(summary)
    if results is not None:
        assert not failures and not mismatches and transit, "query coverage or Pareto parity failed"


def main():
    if not BASE_URL:
        raise ValueError("DATABASE_URL is required")
    WORK.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(exist_ok=True)
    for name in ("gtfs_zip", "gtfs_uncompressed"):
        (ROOT / "temp" / name).mkdir(parents=True, exist_ok=True)
    day_text = os.environ.get("BENCH_SERVICE_DATE")
    day = date.fromisoformat(day_text) if day_text else (
        datetime.now(ZoneInfo("Europe/London")).date() + timedelta(days=1))
    if not day_text:
        while day.weekday() >= 5:
            day += timedelta(days=1)
    first_day = (day - date(1970,1,1)).days - 7
    seed = int(os.environ.get("BENCH_SEED", "20261206"))
    document = json.loads((ATLAS / ATLAS_FEED).read_text())
    entries = atlas_static(document)
    feed_ids = [f["id"] for f in entries]
    cfg = config(feed_ids)
    release = release_manifest()
    archives = WORK / "snapshots"
    inputs = snapshot(document, release, archives)
    dump(OUT / "inputs.json", {"atlas_file": str(ATLAS_FEED), "release_id": release["id"],
         "release_tag": release["tag_name"], "feeds": inputs, "service_date": day.isoformat(),
         "first_utc_day": first_day, "days": 35, "seed": seed})
    disk("after GTFS download")
    build_osr(cfg)
    counts = ingest(cfg, feed_ids, archives)
    builds = build_formats(cfg, feed_ids, first_day, counts)
    report(builds, None, None)
    queries = query_set(day, seed)
    results = {mode: run_queries(mode, cfg, queries) for mode in MODES}
    report(builds, results, queries)


if __name__ == "__main__":
    main()
