#!/usr/bin/env python3
"""SNCB experiment: contract the physical display graph independently of route membership.

Run only against the disposable benchmark database. The detailed, route-attributed
corridors remain authoritative; the sidecar stores a linear reference to each of
those rows instead of copying route or shape sets at every membership boundary.
All measures use EPSG:3857 metres (not geodesic metres).
"""
from collections import defaultdict
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest

OUT = Path("benchmark-results")
MAX_LENGTH = 100_000.0
MAX_VERTICES = 1024
STYLE = ("onestop_feed_id", "chateau", "agency_id", "group_id", "route_type",
         "color", "text_color", "route_label", "stop_to_stop_generated")
FILTER = """onestop_feed_id='f-sncb' AND allowed_spatial_query AND use_for_map
            AND scope='operator_map' AND route_type=2"""

def psql(sql, capture=False):
    return subprocess.run(["psql", os.environ["DATABASE_URL"], "-X", "-v",
                           "ON_ERROR_STOP=1", "-At", "-c", sql],
                          check=True, text=True, capture_output=capture).stdout

def length(points):
    return sum(math.dist(a, b) for a, b in zip(points, points[1:]))

def chains(edges):
    """Consume each edge once; contract exact-coordinate degree-two chains.

    The degree counts all noncollapsed edges, including differently styled ones.
    Never connect merely nearby endpoints, nor infer a junction at a crossing.
    The original row identity and orientation are kept for each interval.
    """
    incidence = defaultdict(list)
    lengths = []
    for i, e in enumerate(edges):
        p = e["points"]
        if len(p) < 2 or not all(len(q) == 2 and all(math.isfinite(v) for v in q) for q in p):
            raise ValueError(f"Invalid display geometry for {e['key']!r}")
        m = length(p)
        if not math.isfinite(m):
            raise ValueError(f"Nonfinite display length for {e['key']!r}: {m}")
        lengths.append(m)
        # A collapsed source corridor still owns route membership, but it is
        # not a physical edge and must not change the degree at its endpoint.
        if m == 0:
            continue
        incidence[p[0]].append((i, 0))
        incidence[p[-1]].append((i, 1))
    links = [[None, None] for _ in edges]
    for ends in incidence.values():
        if len(ends) != 2:
            continue
        (a, sa), (b, sb) = ends
        if a != b and edges[a]["style"] == edges[b]["style"]:
            links[a][sa] = (b, sb)
            links[b][sb] = (a, sa)
    used = set()
    # Emit each collapsed corridor independently with its exact source key.
    # It has one point measure, no drawable extent and no graph neighbours.
    for i, m in enumerate(lengths):
        if m == 0:
            e = edges[i]
            used.add(i)
            yield e["style"], e["points"], [(e["key"], 0.0, 0.0, False)]
    # First traverse from real boundaries, then closed cycles and residual
    # pieces after size limits. A single input edge is never truncated.
    for boundary in (True, False):
        for first in range(len(edges)):
            if first in used:
                continue
            if links[first][0] is None:
                side = 0
            elif links[first][1] is None:
                side = 1
            elif boundary:
                continue
            else:
                side = 0
            i = first
            while i not in used:
                points, members = [], []
                total = 0.0
                style = edges[i]["style"]
                while i not in used:
                    e = edges[i]
                    p = e["points"] if side == 0 else e["points"][::-1]
                    if points and (total + lengths[i] > MAX_LENGTH
                                   or total + lengths[i] == total
                                   or len(points) + len(p) - 1 > MAX_VERTICES):
                        break
                    assert e["style"] == style
                    if points:
                        assert points[-1] == p[0]
                        points.extend(p[1:])
                    else:
                        points.extend(p)
                    members.append((e["key"], total, total + lengths[i], side == 1))
                    total += lengths[i]
                    used.add(i)
                    nxt = links[i][1 - side]
                    if nxt is None:
                        break
                    i, side = nxt
                assert members
                yield style, points, members
                # A cap leaves i unconsumed; resume at that endpoint.
                if i in used:
                    break
    assert len(used) == len(edges)

def ewkt(points):
    return "SRID=3857;LINESTRING(" + ",".join(
        f"{x:.17g} {y:.17g}" for x, y in points) + ")"

def write_csv(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        for row in rows:
            writer.writerow([r"\N" if v is None else v for v in row])

def load():
    started = time.perf_counter()
    assert os.environ.get("ONLY_FEED_ID") == "f-sncb", "benchmark database only"
    assert os.environ.get("SNCB_AB_DISPOSABLE_DB") == "1"
    OUT.mkdir(exist_ok=True)
    raw = psql(f"""
        SELECT jsonb_build_object(
            'key', jsonb_build_array(attempt_id,group_id,segment_id),
            'style',jsonb_build_array({','.join(STYLE)}),
            'points',ST_AsGeoJSON(ST_Transform(linestring,3857),15,0)::jsonb->'coordinates'
        )::text
        FROM gtfs.rail_map_corridors WHERE {FILTER}
        ORDER BY attempt_id,group_id,segment_id
    """, capture=True)
    edges = []
    for line in raw.splitlines():
        e = json.loads(line)
        e["key"] = tuple(e["key"])
        e["style"] = tuple(e["style"])
        e["points"] = [tuple(p) for p in e["points"]]
        edges.append(e)
    assert edges and len({e["key"] for e in edges}) == len(edges)
    display, intervals = [], []
    for style, points, members in chains(edges):
        cid = hashlib.sha256(json.dumps([style, [m[0] for m in members]],
                                        separators=(",", ":")).encode()).hexdigest()
        display.append((cid, *style, ewkt(points)))
        for key, start, end, reverse in members:
            intervals.append((cid, *key, start, end, reverse))
    assert len(intervals) == len(edges) and len(display) <= len(edges)
    zero_length_segments = sum(start == end for _, _, _, _, start, end, _ in intervals)
    print(f"Collapsed source corridors retained as membership-only rows: {zero_length_segments}")
    psql("""
        CREATE SCHEMA sncb_ab;
        CREATE TABLE sncb_ab.display_corridors (
            corridor_id text PRIMARY KEY,
            onestop_feed_id text NOT NULL, chateau text NOT NULL,
            agency_id text, group_id text NOT NULL, route_type smallint NOT NULL,
            color text, text_color text, route_label text,
            stop_to_stop_generated boolean,
            geom geometry(LineString,3857) NOT NULL,
            geom_z9 geometry(LineString,3857) GENERATED ALWAYS AS
                (CASE WHEN ST_Length(geom)>0 THEN ST_Simplify(geom,75.0,true) END) STORED,
            geom_z11 geometry(LineString,3857) GENERATED ALWAYS AS
                (CASE WHEN ST_Length(geom)>0 THEN ST_Simplify(geom,20.0,true) END) STORED
        );
        CREATE TABLE sncb_ab.membership_intervals (
            corridor_id text NOT NULL REFERENCES sncb_ab.display_corridors,
            attempt_id text NOT NULL, group_id text NOT NULL, segment_id text NOT NULL,
            start_m double precision NOT NULL, end_m double precision NOT NULL,
            reversed boolean NOT NULL,
            PRIMARY KEY(attempt_id,group_id,segment_id),
            CHECK(start_m >= 0 AND end_m >= start_m)
        );
        CREATE INDEX sncb_ab_membership_measure ON sncb_ab.membership_intervals
            (corridor_id,start_m,end_m);
    """)
    for name, rows, columns in [
        ("display_corridors", display, "corridor_id," + ",".join(STYLE) + ",geom"),
        ("membership_intervals", intervals,
         "corridor_id,attempt_id,group_id,segment_id,start_m,end_m,reversed"),
    ]:
        path = OUT / f"separated-{name}.csv"
        write_csv(path, rows)
        psql(rf"\copy sncb_ab.{name} ({columns}) FROM '{path.resolve()}' WITH (FORMAT csv, NULL '\N')")
        # Keep only small diagnostics, not copies of the full database.
        path.unlink()
    psql("""
        CREATE INDEX sncb_ab_display_z9 ON sncb_ab.display_corridors USING gist(geom_z9);
        CREATE INDEX sncb_ab_display_z11 ON sncb_ab.display_corridors USING gist(geom_z11);
        ANALYZE sncb_ab.display_corridors;
        ANALYZE sncb_ab.membership_intervals;
        -- Exact membership lookup by measure on the unsimplified display line.
        -- Do not assign the union of all route IDs to an entire chain.
        CREATE FUNCTION sncb_ab.routes_at(id text, measure double precision)
        RETURNS TABLE(route_id text) LANGUAGE sql STABLE AS $$
            SELECT DISTINCT r.route_id
            FROM sncb_ab.membership_intervals m
            JOIN gtfs.rail_map_corridors c
              ON c.onestop_feed_id='f-sncb' AND c.scope='operator_map'
             AND c.route_type=2 AND c.allowed_spatial_query AND c.use_for_map
             AND c.attempt_id=m.attempt_id AND c.group_id=m.group_id
             AND c.segment_id=m.segment_id
            CROSS JOIN LATERAL unnest(c.routes) AS r(route_id)
            WHERE m.corridor_id=id AND measure >= m.start_m AND measure <= m.end_m
              AND r.route_id IS NOT NULL
            ORDER BY r.route_id
        $$;
    """)
    # Each authoritative segment must map to exactly one interval. Compare the
    # reconstructed geometry and lengths, rather than only global route IDs.
    verification = json.loads(psql(f"""
        WITH detailed AS (
            SELECT attempt_id,group_id,segment_id,
                   ST_Transform(linestring,3857) AS geom
            FROM gtfs.rail_map_corridors WHERE {FILTER}
        ), checks AS (
            SELECT s.segment_id, m.corridor_id,
                   CASE WHEN ST_Length(d.geom)=0 THEN d.geom
                        WHEN ST_Length(d.geom)>0 THEN
                           ST_LineSubstring(d.geom,
                               LEAST(1.0,m.start_m/ST_Length(d.geom)),
                               LEAST(1.0,m.end_m/ST_Length(d.geom))) END AS piece,
                   s.geom AS expected, m.end_m-m.start_m AS measure_length,
                   ST_Length(d.geom) AS chain_length, m.start_m, m.end_m,
                   m.reversed, d.geom_z9, d.geom_z11
            FROM detailed s
            LEFT JOIN sncb_ab.membership_intervals m USING(attempt_id,group_id,segment_id)
            LEFT JOIN sncb_ab.display_corridors d USING(corridor_id)
        )
        SELECT jsonb_build_object(
            'segments', count(*), 'unmapped',count(*) FILTER (WHERE corridor_id IS NULL),
            'invalid_intervals',count(*) FILTER (WHERE
                CASE WHEN piece IS NULL THEN true
                     WHEN ST_Length(expected)=0 THEN
                         chain_length<>0 OR start_m<>0 OR end_m<>0 OR reversed OR
                         geom_z9 IS NOT NULL OR geom_z11 IS NOT NULL OR
                         COALESCE(ST_Distance(ST_StartPoint(piece),ST_StartPoint(expected))>0.001,true)
                     ELSE
                         chain_length<=0 OR measure_length<=0 OR
                         COALESCE(ST_HausdorffDistance(piece,expected,0.25)>0.001,true) OR
                         abs(ST_Length(expected)-measure_length)>0.001 OR end_m>chain_length+0.001
                END)
        )::text FROM checks
    """, capture=True))
    assert verification == {"segments": len(edges), "unmapped": 0, "invalid_intervals": 0}, verification
    stats = json.loads(psql("""
        SELECT jsonb_build_object('display_corridors',count(*),
            'renderable_display_corridors',count(*) FILTER (WHERE ST_Length(geom)>0),
            'zero_length_corridors',count(*) FILTER (WHERE ST_Length(geom)=0),
            'vertices',sum(ST_NPoints(geom)),
            'length_m',COALESCE(sum(ST_Length(ST_Transform(geom,4326)::geography))
                FILTER (WHERE ST_Length(geom)>0),0),
            'display_relation_bytes',pg_total_relation_size('sncb_ab.display_corridors'),
            'membership_relation_bytes',pg_total_relation_size('sncb_ab.membership_intervals'))::text
        FROM sncb_ab.display_corridors
    """, capture=True))
    assert stats["zero_length_corridors"] == zero_length_segments, stats
    stats.update(verification, membership_intervals=len(intervals),
                 build_seconds=time.perf_counter()-started)
    (OUT / "separated-display.json").write_text(json.dumps(stats, indent=2))
    print(json.dumps(stats, indent=2))

class ChainTests(unittest.TestCase):
    @staticmethod
    def edge(name, points, style=("SNCB",)):
        return {"key": (name,), "points": points, "style": style}

    def test_membership_changes_do_not_split_geometry(self):
        a = self.edge("A", [(0,0),(1,0)])
        b = self.edge("B", [(2,0),(1,0)])
        c = self.edge("C", [(2,0),(3,0)])
        out = list(chains([a,b,c]))
        self.assertEqual(len(out),1)
        _, points, members = out[0]
        self.assertEqual(points,[(0,0),(1,0),(2,0),(3,0)])
        self.assertEqual(members,[(("A",),0,1,False),(("B",),1,2,True),(("C",),2,3,False)])

    def test_branch_gap_and_style_boundary(self):
        es = [self.edge("A",[(0,0),(1,0)]), self.edge("B",[(1,0),(2,0)]),
              self.edge("C",[(1,0),(1,1)]), self.edge("D",[(2.01,0),(3,0)]),
              self.edge("E",[(3,0),(4,0)],("other",))]
        self.assertEqual(len(list(chains(es))),5)

    def test_collapsed_edges_keep_membership_without_blocking_contraction(self):
        es = [self.edge("A",[(0,0),(1,0)]), self.edge("zero",[(1,0),(1,0)]),
              self.edge("B",[(1,0),(2,0)]), self.edge("isolated",[(5,5),(5,5),(5,5)])]
        out = list(chains(es))
        self.assertEqual(len(out),3)
        self.assertEqual(out[0], (("SNCB",), [(1,0),(1,0)], [(("zero",),0,0,False)]))
        self.assertEqual(out[1], (("SNCB",), [(5,5),(5,5),(5,5)], [(("isolated",),0,0,False)]))
        self.assertEqual(out[2], (("SNCB",), [(0,0),(1,0),(2,0)],
                                  [(("A",),0,1,False),(("B",),1,2,False)]))

    def test_all_collapsed_edges_and_nonfinite_input(self):
        es = [self.edge("A",[(0,0),(0,0)]), self.edge("B",[(0,0),(0,0)])]
        self.assertEqual(len(list(chains(es))),2)
        with self.assertRaisesRegex(ValueError, "bad"):
            list(chains([self.edge("bad",[(0,0),(math.inf,0)])]))

    def test_positive_closed_edge_is_not_collapsed(self):
        es = [self.edge("loop",[(0,0),(1,0),(0,0)])]
        self.assertEqual(list(chains(es))[0][2],[(("loop",),0,2,False)])

    def test_crossing_is_not_noded(self):
        es = [self.edge("A",[(0,0),(2,2)]), self.edge("B",[(0,2),(2,0)])]
        self.assertEqual(len(list(chains(es))),2)

    def test_cycle_and_cap_preserve_all_intervals(self):
        es = [self.edge("A",[(0,0),(1,0)]), self.edge("B",[(1,0),(1,1)]),
              self.edge("C",[(1,1),(0,0)])]
        self.assertEqual(len(list(chains(es))),1)
        es = [self.edge("A",[(0,0),(MAX_LENGTH,0)]),
              self.edge("B",[(MAX_LENGTH,0),(MAX_LENGTH+1,0)])]
        out = list(chains(es))
        self.assertEqual(len(out),2)
        self.assertEqual(sum(len(m) for _,_,m in out),2)

if __name__ == "__main__":
    if sys.argv[1:] == ["test"]:
        unittest.main(argv=[sys.argv[0]])
    elif sys.argv[1:] == ["build"]:
        load()
    else:
        raise SystemExit("usage: sncb_display_ab.py test|build")
