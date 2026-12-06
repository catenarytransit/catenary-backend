#!/usr/bin/env python3
"""Compare static Gentian graph sparsification; no FILTRA in either variant.

One warm persistent worker at a time avoids holding two copies of SoCal OSR.
Both runs use the same ordered requests and fixed seed. Startup and compile
time are recorded separately, never included in the query speedup.
"""
import json
import math
import os
import random
import re
import statistics
import subprocess
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import swiss_dominance as bench

OUT = bench.OUT
MODES = ("baseline", "pruned")
METRICS = ("raptor_ms", "query_total_ms", "request_wall_ms",
           "footpath_edges_examined", "routes_scanned", "stop_events_scanned",
           "labels_improved", "transport_lookup_calls")


class Worker(bench.BenchmarkWorker):
    def __enter__(self):
        config = OUT / f"{self.mode}-regions.toml"
        data = (Path("compiled") / self.mode).resolve()
        boundary = Path("routing_regions/california.geojson").resolve()
        config.write_text(
            'schema_version = 1\n'
            f'data_dir = {json.dumps(str(data))}\n'
            '[[regions]]\nid = "southern-california"\nname = "SoCal bus experiment"\n'
            f'geojson = [{json.dumps(str(boundary))}]\n'
        )
        cmd = [bench.BIN / "edelweiss", "--regions-config", config,
               "--catenary-config", Path("catenaryconfig.toml").resolve(),
               "--benchmark-stdin", "--database-url", bench.BASE_URL]
        self.log = self.log_path.open("wb")
        start = time.perf_counter_ns()
        try:
            self.process = subprocess.Popen([str(x) for x in cmd],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log,
                env=dict(os.environ, EDELWEISS_ENABLE_FILTRA="0",
                         EDELWEISS_BENCH_STATIC_FOOTPATHS="1"),
                text=True, encoding="utf-8", bufsize=1)
            self.reader = threading.Thread(target=self._read_stdout, daemon=True)
            self.reader.start()
            ready = self._receive(1800)
            assert ready["ready"] and ready["precomputed_preparation"] == [], ready
            bench.dump(OUT / f"{self.mode}-startup.json",
                       dict(ready, startup_wall_ms=(time.perf_counter_ns()-start)/1e6))
            return self
        except BaseException:
            self.close()
            raise

    def request(self, request):
        start = time.perf_counter_ns()
        self.process.stdin.write(json.dumps(request, separators=(",", ":")) + "\n")
        self.process.stdin.flush()
        record = self._receive(300)
        wall = (time.perf_counter_ns()-start)/1e6
        if "error" in record:
            return {"error": record["error"], "outside": "is outside all" in record["error"]}
        response, timing = record["response"], record["timings"]
        stats = response["debugOutput"]["raptor"]
        result = {
            "signature": sorted({(kind, i["startTime"], i["endTime"], i["transfers"])
                for kind, entries in (("transit", response["itineraries"]),
                                      ("direct", response.get("direct", [])))
                for i in entries}),
            "budget_exhausted": bool(stats.get("profile_budget_exhausted")),
            "request_wall_ms": wall,
        }
        for key in METRICS:
            if key != "request_wall_ms":
                result[key] = timing[key] if key in timing else stats[key]
        return result


def build_info(mode):
    folder = Path("compiled") / mode
    info = json.loads((OUT / f"{mode}-sources.json").read_text())
    log = (OUT / f"{mode}-gentian.log").read_text()
    matches = re.findall(r"Wrote (\d+) bytes; (\d+) stops, (\d+) RAPTOR routes, (\d+) trips, (\d+) footpaths", log)
    assert matches, f"Missing Gentian counts for {mode}"
    counts = dict(zip(("bytes", "stops", "routes", "trips", "footpaths"), map(int, matches[-1])))
    counts["sizes"] = {p.name: p.stat().st_size for p in folder.glob("southern-california.*")}
    counts["sources"] = sorted(info["sources"], key=lambda row: json.dumps(row, sort_keys=True))
    if mode == "pruned":
        pattern = r"before=(\d+) after=(\d+) source_witness=(\d+) nearer_witness=(\d+) elapsed_ms=(\d+)"
        m = re.search(pattern, log)
        assert m, "Pruning pass did not run"
        counts["pruning"] = dict(zip(("before","after","source_witness","nearer_witness","elapsed_ms"), map(int,m.groups())))
        assert counts["pruning"]["after"] == counts["footpaths"]
    return counts


def make_requests():
    day = date.fromisoformat(os.environ["BENCH_SERVICE_DATE"])
    tz = ZoneInfo("America/Los_Angeles")
    midnight = datetime(day.year, day.month, day.day, tzinfo=tz)
    rng = random.Random(20261202)
    rows = bench.sql(bench.BASE_URL, """
        SELECT DISTINCT ST_Y(point), ST_X(point)
        FROM gtfs.stops WHERE point IS NOT NULL
          AND (cardinality(route_types)>0 OR cardinality(children_route_types)>0)
        ORDER BY 1,2
    """).splitlines()
    stops = sorted({(round(float(a),6), round(float(b),6))
                    for a,b in (r.split("|") for r in rows)
                    if 32.7 <= float(a) <= 34.8 and -119 <= float(b) <= -117})
    assert len(stops)>100
    fixed = [("uci-cityhall",(33.6461,-117.8427),(34.0537,-118.2428)),
             ("alhambra-pier",(34.0931745,-118.1312313),(34.01023,-118.49635)),
             ("alhambra-local",(34.078,-118.124),(34.094,-118.137))]
    # Resolve the screenshot stops by feed + normalized GTFS name, never by
    # transient timetable index. Use nearby actual stops and remote endpoints.
    landmarks = bench.sql(bench.BASE_URL, """
        SELECT DISTINCT regexp_replace(lower(COALESCE(name,displayname,gtfs_id)),
                  '[^a-z0-9]', '', 'g'), ST_Y(point), ST_X(point)
        FROM gtfs.stops WHERE point IS NOT NULL
        AND regexp_replace(lower(COALESCE(name,displayname,gtfs_id)),
                  '[^a-z0-9]', '', 'g') IN
                  ('culvercampus','culverharvard','culveruniversity',
                   'atlanticglendon','atlanticsanmarino','atlanticvalley','valleyatlantic')
        ORDER BY 1,2,3
    """).splitlines()
    for i, row in enumerate(landmarks):
        name,a,b = row.split("|")
        a = (float(a),float(b))
        candidates = [p for p in stops if 2 <= bench.haversine_km(a,p) <= 12]
        if candidates:
            remote = rng.choice(candidates)
            fixed.extend([(f"{name}-{i}-out",a,remote),(f"{name}-{i}-in",remote,a)])
    bench.dump(OUT / "screenshot-landmarks.json", landmarks)
    count = int(os.environ.get("BENCH_RANDOM_QUERIES","1000"))
    speed = float(os.environ["BENCH_SPEEDS"])
    requests = []
    def add(name,a,b,minute,reverse):
        ts = int((midnight+timedelta(minutes=minute)).timestamp())
        request = {"from":{"lat":a[0],"lon":a[1]},"to":{"lat":b[0],"lon":b[1]},
                   "pedestrianSpeed":speed,"benchmarkPruningVariant":"main",
                   "access":[],"egress":[],"direct_walk_seconds":None,
                   "max_journey_duration_seconds":43200,"search_window_seconds":3600,
                   "detailed_legs":False}
        direction = "arrive" if reverse else "depart"
        request["arrival_unix_seconds" if reverse else "departure_unix_seconds"] = ts
        requests.append({"id":f"{name}-{direction}", "direction":direction,
                         "distance_km":bench.haversine_km(a,b),"request":request})
    for name,a,b in fixed:
        for reverse in (False, True):
            add(name,a,b,480,reverse)
    # Keep the original 3-120 km distance range for 75% and add 25% local
    # cases to make the bus heuristic visible rather than rail-dominated.
    for i in range(count):
        low,high = (0.5,3) if i%4==0 else (3,120)
        for _ in range(10000):
            a,b = rng.sample(stops,2)
            if low <= bench.haversine_km(a,b) <= high:
                add(f"random-{i:04d}",a,b,rng.randrange(360,1200),bool(i%2))
                break
        else:
            raise RuntimeError(f"Failed to generate random query {i}")
    return requests


def covers(candidate, objective):
    kind, start, end, transfers = objective
    return any(k == kind and s >= start and e <= end and t <= transfers
               for k,s,e,t in candidate)


def report(requests, results, builds, rounds):
    rows, regressions, errors = [], [], []
    for case in requests:
        key = case["id"]
        by_mode = {mode: results[mode][key] for mode in MODES}
        all_runs = [v for runs in by_mode.values() for v in runs]
        if all(v.get("outside") for v in all_runs):
            errors.append({"id":key,"reason":"both outside region"})
            continue
        if any("error" in v or v.get("budget_exhausted") for v in all_runs):
            errors.append({"id":key,"reason":"error or budget exhausted","runs":by_mode})
            continue
        baseline, pruned = by_mode["baseline"][0]["signature"], by_mode["pruned"][0]["signature"]
        unstable = any(v["signature"] != runs[0]["signature"]
                       for runs in by_mode.values() for v in runs)
        lost = [x for x in baseline if not covers(pruned,x)]
        no_transit = any(x[0]=="transit" for x in baseline) and not any(x[0]=="transit" for x in pruned)
        row = {"id":key,"distance_km":case["distance_km"],"direction":case["direction"],
               "pareto_changed":baseline!=pruned,"lost_objectives":len(lost),
               "lost_all_transit":no_transit,"unstable":unstable}
        for mode,runs in by_mode.items():
            for metric in METRICS:
                row[f"{mode}_{metric}"] = statistics.median(v[metric] for v in runs[1:])
        rows.append(row)
        if baseline!=pruned or unstable:
            regressions.append(dict(row,baseline=baseline,pruned=pruned,lost=lost))
    def summarize(subset):
        if not subset:
            return {}
        out = {"pairs":len(subset),"changed":sum(x["pareto_changed"] for x in subset),
               "lost_objectives_queries":sum(x["lost_objectives"]>0 for x in subset),
               "lost_all_transit":sum(x["lost_all_transit"] for x in subset),
               "unstable":sum(x["unstable"] for x in subset)}
        for metric in METRICS:
            a=[x[f"baseline_{metric}"] for x in subset]
            b=[x[f"pruned_{metric}"] for x in subset]
            out[metric]={"baseline_median":statistics.median(a),"pruned_median":statistics.median(b),
                         "baseline_p95":bench.percentile(a,95),"pruned_p95":bench.percentile(b,95),
                         "aggregate_speedup":sum(a)/sum(b) if sum(b)>0 else None}
            ratios=[x/y for x,y in zip(a,b) if x>0 and y>0]
            out[metric]["geometric_speedup"]=math.exp(statistics.mean(map(math.log,ratios))) if ratios else None
        return out
    summary={"builds":builds,"total_requests":len(requests),"excluded":len(errors),
             "all":summarize(rows),
             "distance":{f"{lo}-{hi}km":summarize([r for r in rows if lo<=r["distance_km"]<hi])
                         for lo,hi in [(0,3),(3,10),(10,30),(30,60),(60,121)]},
             "direction":{d:summarize([r for r in rows if r["direction"]==d]) for d in ("depart","arrive")}}
    bench.dump(OUT/"paired-summary.json",summary)
    bench.dump(OUT/"paired-queries.json",rows)
    bench.dump(OUT/"pareto-changes.json",regressions)
    bench.dump(OUT/"excluded-queries.json",errors)
    assert rows, "No valid paired queries"
    before,after=builds["baseline"]["footpaths"],builds["pruned"]["footpaths"]
    lines=["## Gentian bus footpath pruning",
           f"Speed: {os.environ['BENCH_SPEEDS']} m/s; {len(rows)}/{len(requests)} complete pairs.",
           f"Footpaths: {before:,} → {after:,} ({100*(1-after/max(before,1)):.2f}% removed).",
           f"Changed Pareto sets: {summary['all']['changed']}; lost objectives: {summary['all']['lost_objectives_queries']}; lost all transit: {summary['all']['lost_all_transit']}.",
           "", "| Metric | Baseline median | Pruned median | Aggregate speedup |",
           "|---|---:|---:|---:|"]
    for metric,m in ((k,summary["all"][k]) for k in METRICS):
        ratio=m["aggregate_speedup"]
        ratio_text=f"{ratio:.3f}x" if ratio is not None else "n/a"
        lines.append(f"| {metric} | {m['baseline_median']:.3f} | {m['pruned_median']:.3f} | {ratio_text} |")
    text="\n".join(lines)+"\n"
    print(text,flush=True)
    (OUT/"summary.md").write_text(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"],"a") as f: f.write(text)
    # Approximate pruning deliberately permits quality changes; infrastructure
    # failures are distinct and fail CI after preserving all diagnostics.
    assert not any(e["reason"] != "both outside region" for e in errors), "Query errors or budget exhaustion"


def main():
    OUT.mkdir(exist_ok=True)
    builds={mode:build_info(mode) for mode in MODES}
    for k in ("stops","routes","trips","sources"):
        assert builds["baseline"][k]==builds["pruned"][k], f"Different schedule input: {k}"
    assert builds["pruned"]["pruning"]["before"]==builds["baseline"]["footpaths"]
    requests=make_requests()
    bench.dump(OUT/"requests.json",requests)
    rounds=int(os.environ.get("BENCH_ROUNDS","2"))
    assert 1<=rounds<=20
    results={}
    # Same sequence for each graph, no process startup in timing. Vary which
    # graph runs first between speeds to reduce systematic ordering bias.
    order=MODES if round(float(os.environ["BENCH_SPEEDS"])*1000)%3==0 else MODES[::-1]
    for mode in order:
        results[mode]={}
        with Worker(mode) as worker, (OUT/f"{mode}-samples.jsonl").open("w") as log:
            for index,case in enumerate(requests):
                records=[]
                for iteration in range(rounds+1):
                    row=worker.request(case["request"])
                    records.append(row)
                    log.write(json.dumps(dict(id=case["id"],iteration=iteration,**row))+"\n")
                    log.flush()
                results[mode][case["id"]]=records
                if index%50==0: print(f"{mode}: {index+1}/{len(requests)}",flush=True)
    report(requests,results,builds,rounds)


if __name__=="__main__":
    main()
