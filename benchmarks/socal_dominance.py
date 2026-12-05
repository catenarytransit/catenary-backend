#!/usr/bin/env python3
"""SoCal A/B on one compiled timetable, using the Swiss benchmark runner."""
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
import swiss_dominance as bench

def main():
    bench.OUT.mkdir(exist_ok=True)
    bench.config = lambda url: Path("catenaryconfig.toml")
    bench.WORK = Path(".")
    # Swiss runner expects WORK/main/regions.toml. Use absolute path contents
    # so both variants resolve the exact same timetable and boundaries.
    original = Path("routing_regions.toml").resolve()
    bench.WORK = Path("temp/socal-dominance").resolve()
    target = bench.WORK / "main" / "regions.toml"
    target.parent.mkdir(parents=True, exist_ok=True)
    text = original.read_text().replace('data_dir = "compiled/routing"', 'data_dir = "' + str(Path("compiled/routing").resolve()) + '"').replace('"routing_regions/california.geojson"', '"' + str(Path("routing_regions/california.geojson").resolve()) + '"')
    target.write_text(text)
    day = date.fromisoformat(os.environ["BENCH_SERVICE_DATE"]) if os.environ.get("BENCH_SERVICE_DATE") else datetime.now(ZoneInfo("America/Los_Angeles")).date() + timedelta(days=1)
    stamp = int(datetime(day.year, day.month, day.day, 8, tzinfo=ZoneInfo("America/Los_Angeles")).timestamp())
    rounds = int(os.environ.get("BENCH_ROUNDS", "5"))
    count = int(os.environ.get("BENCH_RANDOM_QUERIES", "60"))
    assert 1 <= rounds <= 20 and count > 0
    # Seed and distance bounds match Swiss methodology; same exact requests
    # for the two variants. Sample actual served stops in the restricted feeds.
    import random
    rng = random.Random(20261202)
    rows = bench.sql(bench.BASE_URL, "SELECT ST_Y(point), ST_X(point) FROM gtfs.stops WHERE point IS NOT NULL AND (cardinality(route_types)>0 OR cardinality(children_route_types)>0) ORDER BY onestop_feed_id, gtfs_id").splitlines()
    stops = sorted({(round(float(a),6), round(float(b),6)) for a,b in (r.split("|") for r in rows) if 32.7 <= float(a) <= 34.8 and -119 <= float(b) <= -117})
    assert len(stops)>100
    requests = []
    fixed = [("uci-cityhall",(33.6461,-117.8427),(34.0537,-118.2428)),("alhambra-pier",(34.0931745,-118.1312313),(34.01023,-118.49635)),("alhambra-local",(34.078,-118.124),(34.094,-118.137))]
    for name,a,b in fixed:
        requests.append((name,a,b,stamp))
    midnight = datetime(day.year,day.month,day.day,tzinfo=ZoneInfo("America/Los_Angeles"))
    for _ in range(count*100):
        if len(requests)==count+len(fixed): break
        a,b=rng.sample(stops,2)
        if 3 <= bench.haversine_km(a,b) <= 120:
            requests.append((f"random-{len(requests)-len(fixed):03d}",a,b,int((midnight+timedelta(minutes=rng.randrange(360,1200))).timestamp())))
    assert len(requests)==count+len(fixed)
    samples,errors=[],[]
    bench.configure_filtra_window(day, "America/Los_Angeles")
    bench.prepare_persisted_filtra(Path("compiled/routing/southern-california.bin").resolve())
    with bench.benchmark_workers() as workers:
        for index,(name,a,b,t) in enumerate(requests):
            path=bench.OUT/f"{name}-request.json"
            bench.dump(path,{"from":{"lat":a[0],"lon":a[1]},"to":{"lat":b[0],"lon":b[1]},"departure_unix_seconds":t,"access":[],"egress":[],"direct_walk_seconds":None})
            bench.run_query_rounds(workers,name,path,rounds,samples,errors)
    sizes = {p.name:p.stat().st_size for p in Path("compiled/routing").glob("southern-california.*") if p.is_file()}
    assert sizes.get("southern-california.bin", 0) > 0 and sizes.get("southern-california.routing-index.bin", 0) > 0
    bench.report(samples,{"main":{"sizes":sizes}},errors)

if __name__=="__main__":
    main()
