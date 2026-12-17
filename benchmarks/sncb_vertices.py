"""SNCB-only Maple graph + PostGIS MVT benchmark. Run in a disposable CI database."""
import csv
import hashlib
import io
import json
import math
import os
import sys
import zipfile
from collections import defaultdict
from pathlib import Path

import psycopg

out = Path("results")
out.mkdir(exist_ok=True)


def prepare():
    archive = zipfile.ZipFile("sncb.zip")
    print("feed sha256", hashlib.file_digest(open("sncb.zip", "rb"), "sha256").hexdigest())

    def read(table):
        entry, = [p for p in archive.namelist() if Path(p).name == table + ".txt"]
        with archive.open(entry) as f:
            yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig", newline=""))

    agencies = {r.get("agency_id", ""): r["agency_name"] for r in read("agency")}
    routes = {r["route_id"]: r for r in read("routes")
              if int(r["route_type"]) == 2 or 100 <= int(r["route_type"]) < 200}
    stops = {r["stop_id"]: r for r in read("stops")}
    trips = {r["trip_id"]: (r["route_id"], r["shape_id"]) for r in read("trips")
             if r["route_id"] in routes and r.get("shape_id")}
    seq = defaultdict(list)
    for r in read("stop_times"):
        if r["trip_id"] in trips:
            seq[r["trip_id"]].append((int(r["stop_sequence"]), r["stop_id"]))
    patterns = defaultdict(set)
    for trip, (route, shape) in trips.items():
        patterns[route].add((shape, tuple(s for _, s in sorted(seq[trip]))))
    del seq, trips
    shapes = defaultdict(list)
    for r in read("shapes"):
        shapes[r["shape_id"]].append((int(r["shape_pt_sequence"]), float(r["shape_pt_lon"]), float(r["shape_pt_lat"])))
    for k, pts in shapes.items():
        shapes[k] = [p[1:] for p in sorted(pts)]
    assert shapes and patterns
    print("routes", len(patterns), "patterns", sum(map(len, patterns.values())), "shapes", len(shapes))
    with open("input", "w") as f:
        for route, group in sorted(patterns.items()):
            r = routes[route]
            agency = r.get("agency_id") or next(iter(agencies))
            print(json.dumps([agency, route, r.get("route_short_name", ""), len(group)]), file=f)
            for shape, ids in sorted(group):
                stations = []
                for sid in ids:
                    s = stops[sid]
                    parent = s.get("parent_station") or sid
                    if not stations or stations[-1][0] != parent:
                        stations.append([parent, [float(s["stop_lon"]), float(s["stop_lat"])]])
                print(json.dumps([shape, shapes[shape], stations]), file=f)
    Path("meta").write_text(json.dumps([agencies, routes]))


def tiles(db, variant):
    agencies, routes = json.loads(Path("meta").read_text())
    db.execute("DROP TABLE IF EXISTS corridors")
    db.execute("""CREATE TEMP TABLE corridors (
        agency_id text, segment_id text, routes text, from_station_id text, to_station_id text,
        from_node_id text, to_node_id text, source_shape_id text, length_m float8,
        route_label text, color text, text_color text, route_members text, line geometry)""")
    ids = set()
    with db.cursor().copy("COPY corridors FROM STDIN") as stream, open(variant + ".jsonl") as f:
        for line in f:
            agency, segment, members, fs, ts, fn, tn, source, length, points = json.loads(line)
            ids.update(members)
            attrs = []
            for rid in members:
                r = routes[rid]
                attrs.append(dict(agency_id=agency, route_id=rid,
                                  route_label=r.get("route_short_name") or r.get("route_long_name"),
                                  short_name=r.get("route_short_name") or None, long_name=r.get("route_long_name") or None,
                                  color=r.get("route_color") or "FFFFFF", text_color=r.get("route_text_color") or "000000"))
            wkt = "SRID=4326;LINESTRING(" + ",".join(f"{x} {y}" for x, y in points) + ")"
            stream.write_row((agency, segment, json.dumps(members, separators=(",", ":")), fs, ts, fn, tn,
                              source, length, agencies[agency], attrs[0]["color"], attrs[0]["text_color"],
                              json.dumps(attrs, sort_keys=True, ensure_ascii=False), wkt))
    count, km, vertices = db.execute("SELECT count(*),sum(length_m)/1000,sum(ST_NPoints(line)) FROM corridors").fetchone()
    assert count and km > 0
    print(variant, count, km, vertices, len(ids), "routes")
    totals = []
    with (out / (variant + ".csv")).open("w") as f:
        writer = csv.writer(f)
        writer.writerow(["z", "x", "y", "bytes", "without_membership", "geometry_only"])
        for z in (6, 8, 9, 10, 11, 12):
            n = 2 ** z
            x = lambda lon: int(n * (lon + 180) / 360)
            y = lambda lat: int(n * (1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2)
            db.execute("DROP TABLE IF EXISTS features")
            db.execute("""CREATE TEMP TABLE features AS SELECT *,
                CASE WHEN %s THEN ST_Transform(line,3857) ELSE ST_Simplify(ST_Transform(line,3857), %s, true) END AS g FROM corridors""",
                       (z > 11, 75 if z <= 9 else 20 if z <= 11 else 0,))
            db.execute("CREATE INDEX ON features USING gist(g)")
            db.execute("ANALYZE features")
            data = db.execute("""
                SELECT x,y, sizes.* FROM generate_series(%s::int,%s::int) AS t(x),
                generate_series(%s::int,%s::int) AS u(y)
                CROSS JOIN LATERAL (
                  WITH q AS MATERIALIZED (
                    SELECT 'f-sncb'::text onestop_feed_id,'sncb'::text chateau,segment_id shape_id,
                    color,text_color,route_label,routes,2::bigint route_type,false stop_to_stop_generated,
                    'segment'::text geometry_type,route_members,segment_id,agency_id,'operator_map'::text scope,
                    agency_id group_id,from_station_id,to_station_id,from_node_id,to_node_id,source_shape_id,length_m,
                    ST_CollectionExtract(ST_AsMVTGeom(g,ST_TileEnvelope(%s::int,x,y),4096,64,true),2) geom
                    FROM features WHERE g && ST_TileEnvelope(%s::int,x,y,margin=>64.0/4096)
                    ORDER BY segment_id),
                  slim AS (SELECT onestop_feed_id,chateau,shape_id,color,text_color,route_label,
                    route_type,stop_to_stop_generated,geometry_type,segment_id,agency_id,scope,
                    group_id,from_station_id,to_station_id,from_node_id,to_node_id,source_shape_id,length_m,geom FROM q),
                  lines AS (SELECT geom FROM q)
                  SELECT (SELECT octet_length(ST_AsMVT(q,'data',4096,'geom')) FROM q),
                         (SELECT octet_length(ST_AsMVT(slim,'data',4096,'geom')) FROM slim),
                         (SELECT octet_length(ST_AsMVT(lines,'data',4096,'geom')) FROM lines)
                ) sizes""",
                (x(2.5),x(6.41),y(51.51),y(49.49),z,z)).fetchall()
            writer.writerows((z, *row) for row in data)
            totals.append(sum(row[2] or 0 for row in data))
            print(variant, z, len(data), totals[-1], *(sum(r[i] or 0 for r in data) for i in (3, 4)))
    assert all(totals)
    return [variant, count, round(km, 3), vertices, *totals, sum(totals)], ids


if sys.argv[1] == "prepare":
    prepare()
else:
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        rows, memberships = zip(*(tiles(db, v + str(c)) for v in ("main", "pr") for c in (1024, 4096)))
        report = "|revision|corridors|km|vertices|z6|z8|z9|z10|z11|z12|raw MVT bytes|\n|" + "---|" * 11 + "\n"
        for row in rows:
            report += "|" + "|".join(map(str, row)) + "|\n"
        print(report)
        (out / "summary.md").write_text(report)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(report)
        assert all(ids == memberships[0] for ids in memberships)
