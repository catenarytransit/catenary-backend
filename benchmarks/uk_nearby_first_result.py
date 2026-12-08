#!/usr/bin/env python3
"""Paired UK nearby-departures A/B using real progressive Ramonda frames.

No realtime, no synthetic timetables, no timings for an empty priority frame
counted as first results. Both servers share one immutable Maple import.
"""
import argparse
from collections import defaultdict
from datetime import datetime
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import time
from urllib.request import urlopen
from zoneinfo import ZoneInfo

import psycopg
from websockets.sync.client import connect
from nearby_full import canonical, digest

LANDMARKS = json.loads((Path(__file__).parent / "uk_landmarks.json").read_text())
PHASES = ["priority", "intermediate", "remaining"]


def prepare(args):
    atlas = Path(args.atlas)
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    feeds = {}
    for name in ("dft.gov.uk.dmfr.json", "networkrailuk.dmfr.json"):
        catalog = json.loads((atlas / "feeds" / name).read_text())
        for feed in catalog["feeds"]:
            url = feed.get("urls", {}).get("static_current")
            if url and feed.get("spec") == "gtfs":
                if feed["id"] in feeds:
                    raise RuntimeError("Duplicate catalog feed: " + feed["id"])
                feeds[feed["id"]] = url
    if "f-networkrail" not in feeds or len(feeds) < 100:
        raise RuntimeError("Expected all regional DfT GTFS feeds plus f-networkrail")
    (out / "expected-feeds.json").write_text(json.dumps(feeds, indent=2) + "\n")
    # Maple requires the complete Atlas for chateau computation; restrict
    # ingestion via ONLY_FEED_IDS rather than pruning the catalog itself.
    print(",".join(sorted(feeds)))


def fixture(conn, expected):
    counts = {}
    with conn.cursor() as cur:
        for table in ("stops", "trips_compressed", "itinerary_pattern_meta"):
            cur.execute(
                f"SELECT onestop_feed_id, count(*) FROM gtfs.{table} GROUP BY 1"
            )
            counts[table] = dict(cur.fetchall())
            missing = set(expected) - set(counts[table])
            extra = set(counts[table]) - set(expected)
            if missing or extra:
                raise RuntimeError(f"{table}: missing feeds={sorted(missing)}; "
                                   f"unexpected feeds={sorted(extra)}")
        cur.execute("SELECT count(*) FROM gtfs.osm_stations")
        osm = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM gtfs.stops WHERE "
                    "onestop_feed_id='f-networkrail' AND osm_station_id IS NOT NULL")
        rail_matches = cur.fetchone()[0]
        cur.execute("SELECT chateau, count(*) FROM gtfs.stops GROUP BY 1 ORDER BY 2 DESC")
        chateaux = dict(cur.fetchall())
        if not osm or not rail_matches or "nationalrailuk" not in chateaux:
            raise RuntimeError("National Rail OSM matching or chateau import is missing")
        # Pick one date for both builds, maximizing feed coverage first.
        # Calendar keys include feed and attempt: service IDs are not global.
        cur.execute("""
            WITH days AS (
                SELECT ((now() AT TIME ZONE 'Europe/London')::date + i) AS day
                FROM generate_series(0, 13) AS g(i)
            ), active AS (
                SELECT d.day, c.onestop_feed_id
                FROM days d JOIN gtfs.calendar c
                  ON d.day BETWEEN c.gtfs_start_date AND c.gtfs_end_date
                WHERE (ARRAY[c.monday,c.tuesday,c.wednesday,c.thursday,
                             c.friday,c.saturday,c.sunday])[extract(isodow FROM d.day)::int]
                  AND NOT EXISTS (
                    SELECT 1 FROM gtfs.calendar_dates e
                    WHERE e.onestop_feed_id=c.onestop_feed_id
                      AND e.attempt_id=c.attempt_id AND e.service_id=c.service_id
                      AND e.gtfs_date=d.day
                  )
                UNION ALL
                SELECT d.day, e.onestop_feed_id
                FROM days d JOIN gtfs.calendar_dates e ON e.gtfs_date=d.day
                WHERE e.exception_type=1
            )
            SELECT day, count(DISTINCT onestop_feed_id), count(*)
            FROM active GROUP BY day ORDER BY 2 DESC, 3 DESC, day LIMIT 1
        """)
        day = cur.fetchone()
        if not day:
            raise RuntimeError("No active services in the next 14 days")
        epoch = int(datetime(day[0].year, day[0].month, day[0].day, 9,
                             tzinfo=ZoneInfo("Europe/London")).timestamp())
    return {"counts": counts, "chateaux": chateaux, "osm_stations": osm,
            "rail_matched_stops": rail_matches, "service_day": str(day[0]),
            "active_feeds": day[1], "active_services": day[2],
            "departure_time": epoch, "local_time": "09:00 Europe/London"}


def stop_server(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)


def start_server(binary, port, label, out):
    with (out / f"{label}-ramonda.log").open("wb") as stream:
        proc = subprocess.Popen([str(Path(binary).resolve())],
                                env={**os.environ, "PORT": str(port)},
                                stdout=stream, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 120
    try:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"{label} exited: {proc.returncode}")
            try:
                with urlopen(f"http://127.0.0.1:{port}/", timeout=2) as response:
                    if response.status == 200:
                        return proc
            except (OSError, TimeoutError):
                pass
            time.sleep(.5)
        raise RuntimeError(f"{label} startup timeout")
    except Exception:
        stop_server(proc)
        raise


def departures(data):
    return (
        sum(len(group.get("departures", []))
            for group in data.get("long_distance", []))
        + sum(len(items) for group in data.get("local", [])
              for items in group.get("headsigns", {}).values())
    )


def measure(port, loc, epoch, args, label, sample_id, out, save=False):
    request = {"type": "nearby_departures", "request_id": sample_id,
               "lat": loc["lat"], "lon": loc["lon"], "radius": args.radius,
               "departure_time": epoch, "skip_realtime": True, "rt_timeout_ms": 0,
               "limit_per_station": 10, "limit_per_headsign": 20,
               "progressive": True, "three_phase": True}
    result = {"first_frame_ms": None, "first_result_ms": None, "first_result_phase": None,
              "complete_ms": None, "phases": [], "error": None}
    responses = []
    try:
        # Fresh connection for every sample; handshake excluded. Websockets
        # answers server ping frames, including during a slow query.
        with connect(f"ws://127.0.0.1:{port}/ws/", open_timeout=10,
                     close_timeout=2, max_size=64 * 1024 * 1024,
                     proxy=None) as ws:
            started = time.perf_counter()
            ws.send(json.dumps(request))
            while True:
                left = args.timeout - (time.perf_counter() - started)
                if left <= 0:
                    raise TimeoutError("request deadline exceeded")
                raw = ws.recv(timeout=left)
                arrived = (time.perf_counter() - started) * 1000
                frame = json.loads(raw)
                if frame.get("type") == "error":
                    raise RuntimeError(str(frame))
                if frame.get("request_id") != sample_id:
                    continue
                if frame.get("type") != "nearby_departures":
                    raise RuntimeError(str(frame))
                phase = frame["phase"]
                if len(responses) >= len(PHASES) or phase != PHASES[len(responses)]:
                    raise RuntimeError(f"Unexpected phase {phase}")
                data = frame["data"]
                count = departures(data)
                if result["first_frame_ms"] is None:
                    result["first_frame_ms"] = arrived
                if count > 0 and result["first_result_ms"] is None:
                    result["first_result_ms"] = arrived
                    result["first_result_phase"] = phase
                result["phases"].append({"phase": phase, "arrived_ms": arrived,
                                         "departures": count, "hash": digest(data),
                                         "debug": data.get("debug", {})})
                responses.append({"phase": phase, "data": canonical(data)})
                if frame["complete"]:
                    if phase != PHASES[-1]:
                        raise RuntimeError("Completed before remaining phase")
                    result["complete_ms"] = arrived
                    break
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    if save or result["error"]:
        (out / f"{label}-{loc['id']}-{sample_id}.json").write_text(
            json.dumps({"result": result, "responses": responses}, indent=2) + "\n")
    return result


def median(samples, key):
    values = [s[key] for s in samples if s[key] is not None]
    return statistics.median(values) if values else None


def signature(sample):
    if sample["error"] is not None or sample["complete_ms"] is None:
        return None
    return tuple(p["hash"] for p in sample["phases"])


def fmt(value):
    return "—" if value is None else f"{value:.1f}"


def report(args, data, results, out):
    rows = ["## UK nearby departures: time to first usable result",
            "", f"Imported static feeds: **{len(data['counts']['stops'])}**; "
            f"service day: **{data['service_day']}**, 09:00 Europe/London; "
            f"radius: {args.radius:g} m; {args.rounds} paired samples per location.",
            "", "| Landmark | A first (ms) | B first (ms) | First speedup | "
            "A complete (ms) | B complete (ms) | Parity |",
            "|---|---:|---:|---:|---:|---:|---|"]
    populated = 0
    issues = []
    ratios = []
    pooled = defaultdict(list)
    locations = []
    for loc in LANDMARKS:
        a, b = (results[loc["id"]][x] for x in ("baseline", "candidate"))
        sa, sb = {signature(s) for s in a}, {signature(s) for s in b}
        parity = None not in sa and len(sa) == 1 and sa == sb
        af, bf = median(a, "first_result_ms"), median(b, "first_result_ms")
        ac, bc = median(a, "complete_ms"), median(b, "complete_ms")
        ratio = af / bf if af is not None and bf is not None and bf > 0 else None
        if parity and all(s["first_result_ms"] is not None for s in a + b):
            populated += 1
            if ratio is not None:
                ratios.append(ratio)
        elif loc["id"].startswith("london-") or not parity:
            issues.append(loc["id"])
        for label, samples in (("baseline", a), ("candidate", b)):
            for sample in samples:
                for key in ("first_frame_ms", "first_result_ms", "complete_ms"):
                    if sample[key] is not None:
                        pooled[label, key].append(sample[key])
        locations.append({**loc, "parity": parity, "first_speedup": ratio,
                          "baseline_first_median_ms": af, "candidate_first_median_ms": bf,
                          "baseline_complete_median_ms": ac, "candidate_complete_median_ms": bc})
        rows.append(f"| {loc['name']} | {fmt(af)} | {fmt(bf)} | "
                    f"{'—' if ratio is None else f'{ratio:.2f}x'} | "
                    f"{fmt(ac)} | {fmt(bc)} | {'PASS' if parity else 'FAIL'} |")
    geo = math.exp(statistics.mean(map(math.log, ratios))) if ratios else None
    aggregate = {}
    for (label, key), values in pooled.items():
        sorted_values = sorted(values)
        aggregate.setdefault(label, {})[key] = {
            "p50": statistics.median(values),
            "p95": sorted_values[math.ceil(.95 * len(values)) - 1],
            "samples": len(values)}
    rows += ["", f"Populated and parity-passing landmarks: {populated}/{len(LANDMARKS)}",
             f"Geometric mean first-result speedup: {('—' if geo is None else f'{geo:.2f}x')}",
             "", "| Metric | A p50 / p95 (ms) | B p50 / p95 (ms) |",
             "|---|---:|---:|"]
    for key in ("first_frame_ms", "first_result_ms", "complete_ms"):
        def cell(label):
            stats = aggregate.get(label, {}).get(key)
            return "—" if stats is None else f"{stats['p50']:.1f} / {stats['p95']:.1f}"
        rows.append(f"| {key} | {cell('baseline')} | {cell('candidate')} |")
    rows += ["", "A/B order alternates per landmark and round; handshake excluded. "
             "First result means the first frame with actual departure entries. "
             "Empty priority frames are not wins. Full phase payload parity ignores debug "
             "and unordered JSON arrays. First-frame/first-result observations remain visible even when completion times out; failures still invalidate parity. Missing timings are not treated as zero latency.",
             f"Failures: {', '.join(issues) or 'none'}"]
    md = "\n".join(rows) + "\n"
    (out / "summary.md").write_text(md)
    (out / "uk-nearby-ab.json").write_text(json.dumps({
        "dataset": data, "locations": locations, "samples": results,
        "first_result_geomean_speedup": geo, "aggregate": aggregate,
        "failures": issues, "populated": populated}, indent=2) + "\n")
    print(md, flush=True)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(md)
    if issues or populated < args.minimum_populated:
        raise RuntimeError("UK A/B failed completeness or response parity")


def run(args):
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    expected = json.loads((out / "expected-feeds.json").read_text())
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        data = fixture(conn, expected)
    (out / "fixture.json").write_text(json.dumps(data, indent=2) + "\n")
    print(f"Verified {len(expected)} feeds; {data['active_feeds']} active; "
          f"fixed service day {data['service_day']}", flush=True)
    ports = {"baseline": 52772, "candidate": 52773}
    processes = []
    results = {loc["id"]: {"baseline": [], "candidate": []} for loc in LANDMARKS}
    try:
        for label, binary in (("baseline", args.baseline), ("candidate", args.candidate)):
            processes.append(start_server(binary, ports[label], label, out))
        for round_id in range(-args.warmups, args.rounds):
            for i, loc in enumerate(LANDMARKS):
                order = ["baseline", "candidate"]
                if (i + round_id) % 2:
                    order.reverse()
                for label in order:
                    sample_id = f"r{round_id}"
                    sample = measure(ports[label], loc, data["departure_time"], args,
                                     label, sample_id, out, save=round_id == 0)
                    if round_id >= 0:
                        results[loc["id"]][label].append(sample)
                        with (out / "samples.jsonl").open("a") as f:
                            f.write(json.dumps({"location": loc["id"], "variant": label,
                                                "round": round_id, **sample}) + "\n")
                    print(f"{label} {loc['id']} {sample_id}: "
                          f"first={fmt(sample['first_result_ms'])} ms "
                          f"complete={fmt(sample['complete_ms'])} ms "
                          f"{sample['error'] or ''}", flush=True)
    finally:
        for proc in processes:
            stop_server(proc)
    report(args, data, results, out)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["prepare", "run"])
    parser.add_argument("--atlas", default="transitland-atlas")
    parser.add_argument("--output-dir", default="benchmark-results")
    parser.add_argument("--baseline", default="benchmark-bin/baseline-ramonda")
    parser.add_argument("--candidate", default="benchmark-bin/candidate-ramonda")
    parser.add_argument("--radius", type=float, default=5000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=90)
    parser.add_argument("--minimum-populated", type=int, default=24)
    args = parser.parse_args()
    if args.rounds < 1 or args.warmups < 0 or args.radius <= 0 or args.timeout <= 0:
        parser.error("invalid benchmark settings")
    (prepare if args.mode == "prepare" else run)(args)


if __name__ == "__main__":
    main()
