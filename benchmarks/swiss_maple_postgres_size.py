#!/usr/bin/env python3
"""Compare physical PostgreSQL storage for legacy and unified Maple v2 Swiss imports."""
import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

FEED = "f-u0-switzerland"
OUT = Path("benchmark-results")
WORK = Path("temp/swiss-maple-size")
ATLAS = Path("transitland-atlas")
LEGACY = {"itinerary_pattern"}
V2 = {"maple_v2_structure", "maple_v2_trip_major", "maple_v2_stop_unified"}
ITINERARY = LEGACY | V2 | {"itinerary_pattern_meta"}
DIRECTION = {"direction_pattern", "direction_pattern_meta"}
PATTERNS = ITINERARY | DIRECTION
TIMETABLE = PATTERNS | {"trips_compressed", "calendar", "calendar_dates"}
COUNTS = TIMETABLE | {"stops", "routes"}
COMPONENTS = ("heap_main_bytes", "heap_aux_bytes", "toast_bytes", "index_bytes", "total_bytes")


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def prepare():
    OUT.mkdir(exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    manifest = ATLAS / "feeds/opentransportdata.swiss.dmfr.json"
    doc = json.loads(manifest.read_text())
    feed, = [f for f in doc["feeds"] if f["id"] == FEED and f["spec"] == "gtfs"]
    url = feed["urls"]["static_current"]
    archive = WORK / "switzerland.zip"
    subprocess.run(["curl", "-fL", "--retry", "8", "--retry-all-errors",
                    "--connect-timeout", "60", "--max-time", "2400",
                    "-o", str(archive), url], check=True)
    with zipfile.ZipFile(archive) as z:
        assert {"stops.txt", "trips.txt", "stop_times.txt", "routes.txt"} <= set(z.namelist())
        assert z.testzip() is None, "Corrupted GTFS"
    with archive.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    dump(OUT / "inputs.json", {
        "feed": FEED, "source": "https://opentransportdata.swiss/",
        "gtfs_url": url, "gtfs_bytes": archive.stat().st_size, "gtfs_sha256": digest,
        "atlas_revision": subprocess.check_output(
            ["git", "-C", str(ATLAS), "rev-parse", "HEAD"], text=True).strip(),
        "backend_revision": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True).strip(),
    })
    # Both Maple processes download from one immutable, local ZIP.
    feed["urls"]["static_current"] = "http://127.0.0.1:8765/switzerland.zip"
    manifest.write_text(json.dumps(doc))
    (WORK / "v1.toml").write_text("feeds = []\n")
    (WORK / "v2.toml").write_text('feeds = ["f-u0-switzerland"]\n')


def relation_sizes(conn):
    # pg_table_size includes the entire TOAST relation (including its index).
    # pg_indexes_size counts indexes of the parent table only. Separate these
    # without counting TOAST relations or indexes as independent tables.
    rows = conn.execute("""
        WITH sizes AS (
            SELECT c.relname AS name,
                   pg_relation_size(c.oid) AS heap_main_bytes,
                   pg_table_size(c.oid) AS table_bytes,
                   CASE WHEN c.reltoastrelid = 0 THEN 0::bigint
                        ELSE pg_total_relation_size(c.reltoastrelid) END AS toast_bytes,
                   pg_indexes_size(c.oid) AS index_bytes,
                   pg_total_relation_size(c.oid) AS total_bytes
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'gtfs' AND c.relkind IN ('r', 'm')
        )
        SELECT name, heap_main_bytes,
               table_bytes - heap_main_bytes - toast_bytes AS heap_aux_bytes,
               toast_bytes, index_bytes, total_bytes FROM sizes ORDER BY name
    """).fetchall()
    tables = {}
    for row in rows:
        name = row.pop("name")
        assert all(row[k] >= 0 for k in COMPONENTS), (name, row)
        assert sum(row[k] for k in COMPONENTS[:-1]) == row["total_bytes"], (name, row)
        tables[name] = row
    assert COUNTS <= set(tables), f"Missing physical tables: {COUNTS - set(tables)}"
    unexpected = {n for n in tables if n.startswith("maple_v2_")} - V2
    assert not unexpected, f"Update the benchmark scope for new v2 tables: {unexpected}"
    return tables


def column_sizes(conn, table):
    names = [r["attname"] for r in conn.execute("""
        SELECT a.attname FROM pg_attribute a
        JOIN pg_class c ON c.oid=a.attrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='gtfs' AND c.relname=%s AND a.attnum>0 AND NOT a.attisdropped
        ORDER BY a.attnum
    """, (table,))]
    # One scan per relation. These are per-datum stored sizes, not additive
    # on-disk table sizes: no page/tuple headers, TOAST chunks or indexes.
    projections = [
        sql.SQL("COALESCE(sum(pg_column_size({})),0)::bigint AS {}").format(
            sql.Identifier(name), sql.Identifier(name)) for name in names
    ]
    query = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(projections), sql.Identifier("gtfs", table))
    return conn.execute(query).fetchone()


def logical_digest(conn):
    # Stable content-addressed pattern IDs on both arms; attempt IDs are
    # deliberately excluded. COPY text escapes embedded newlines, so the
    # number of literal newlines is the exact number of output rows.
    query = """
        COPY (
            SELECT itinerary_pattern_id, stop_sequence, stop_id,
                   arrival_time_since_start, departure_time_since_start,
                   interpolated_time_since_start, gtfs_stop_sequence
            FROM gtfs.itinerary_pattern_gentian
            WHERE onestop_feed_id = 'f-u0-switzerland'
            ORDER BY itinerary_pattern_id COLLATE "C", stop_sequence
        ) TO STDOUT
    """
    digest = hashlib.sha256()
    rows = 0
    with conn.cursor() as cur, cur.copy(query) as copy:
        for block in copy:
            data = bytes(block)
            digest.update(data)
            rows += data.count(b"\n")
    return {"rows": rows, "sha256": digest.hexdigest()}


def snapshot(variant, stage):
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True, row_factory=dict_row) as conn:
        data = {
            "variant": variant, "stage": stage,
            "postgres_version": conn.execute("SHOW server_version").fetchone()["server_version"],
            "block_size": conn.execute("SHOW block_size").fetchone()["block_size"],
            "toast_compression": conn.execute("SHOW default_toast_compression").fetchone()["default_toast_compression"],
            "database_bytes": conn.execute(
                "SELECT pg_database_size(current_database()) AS bytes").fetchone()["bytes"],
            "tables": relation_sizes(conn),
        }
        data["indexes"] = conn.execute("""
            SELECT t.relname AS table_name, i.relname AS index_name,
                   pg_relation_size(i.oid) AS bytes
            FROM pg_index x JOIN pg_class t ON t.oid=x.indrelid
            JOIN pg_class i ON i.oid=x.indexrelid
            JOIN pg_namespace n ON n.oid=t.relnamespace
            WHERE n.nspname='gtfs' ORDER BY t.relname,i.relname
        """).fetchall()
        # Persist physical measurements before potentially expensive checks.
        path = OUT / f"{variant}-{stage}.json"
        dump(path, data)
        if stage == "empty":
            return
        counts = {}
        for table in sorted(COUNTS):
            q = sql.SQL("SELECT onestop_feed_id, attempt_id, count(*) AS rows FROM {} GROUP BY 1,2").format(
                sql.Identifier("gtfs", table))
            groups = conn.execute(q).fetchall()
            assert all(g["onestop_feed_id"] == FEED for g in groups), (table, groups)
            counts[table] = sum(g["rows"] for g in groups)
            data.setdefault("attempts", {})[table] = [g["attempt_id"] for g in groups]
        data["counts"] = counts
        data["meta_stop_rows"] = conn.execute(
            "SELECT COALESCE(sum(row_count),0)::bigint AS n FROM gtfs.itinerary_pattern_meta").fetchone()["n"]
        data["v2_dimensions"] = conn.execute("""
            SELECT COALESCE(sum(stop_count::bigint),0)::bigint AS stops,
                   COALESCE(sum(timing_count::bigint),0)::bigint AS timings,
                   COALESCE(sum(stop_count::bigint * timing_count),0)::bigint AS expanded
            FROM gtfs.maple_v2_structure
        """).fetchone()
        dump(path, data)
        data["logical_itinerary"] = logical_digest(conn)
        dump(path, data)
        data["columns"] = {t: column_sizes(conn, t) for t in sorted(PATTERNS)}
        dump(path, data)


def report():
    empty = {v: json.loads((OUT / f"{v}-empty.json").read_text()) for v in ("v1", "v2")}
    loaded = {v: json.loads((OUT / f"{v}-loaded.json").read_text()) for v in ("v1", "v2")}
    b, c = loaded["v1"], loaded["v2"]
    assert set(b["tables"]) == set(c["tables"]) == set(empty["v1"]["tables"]) == set(empty["v2"]["tables"])
    assert all(b[k] == c[k] for k in ("postgres_version", "block_size", "toast_compression"))
    names = sorted(b["tables"])
    with (OUT / "table-sizes.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["variant", "table", "rows", *COMPONENTS, "empty_total_bytes", "net_added_bytes"])
        for v in loaded:
            for t in names:
                row = loaded[v]["tables"][t]
                start = empty[v]["tables"][t]["total_bytes"]
                writer.writerow([v, t, loaded[v]["counts"].get(t, ""), *[row[k] for k in COMPONENTS],
                                 start, row["total_bytes"] - start])
    with (OUT / "index-sizes.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["variant", "table", "index", "bytes"])
        for v in loaded:
            for i in loaded[v]["indexes"]:
                w.writerow([v, i["table_name"], i["index_name"], i["bytes"]])
    with (OUT / "column-datum-sizes.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["variant", "table", "column", "sum_pg_column_size_bytes"])
        for v in loaded:
            for t, columns in loaded[v]["columns"].items():
                for column, size in columns.items():
                    w.writerow([v, t, column, size])

    def total(snapshot, tables, field="total_bytes"):
        return sum(snapshot["tables"][t][field] for t in tables)

    def mib(value):
        return f"{value / 2**20:,.2f}"

    def savings(old, new):
        return f"{100 * (old - new) / old:+.2f}%" if old else "n/a"

    inputs = json.loads((OUT / "inputs.json").read_text())
    lines = [
        "# Swiss Maple v1 vs v2 PostgreSQL storage",
        "",
        f"Feed: {FEED}; source: {inputs['source']}; ZIP SHA-256: {inputs['gtfs_sha256']}",
        f"Backend revision: {inputs['backend_revision']}; PostgreSQL {b['postgres_version']}; "
        f"block size {b['block_size']} bytes; TOAST compression {b['toast_compression']}.",
        "One executable, identical migrated schema, separate clean imports of the same ZIP. "
        "Physical relation sizes after ingestion, before manual VACUUM/repack. "
        "Empty v1/v2 relations are included in both arms; net-added sizes subtract each empty schema.",
        "",
        "| Storage scope | v1 MiB | v2 MiB | Saved MiB | Reduction | v1 net MiB | v2 net MiB |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    scopes = [
        ("Itinerary timing (legacy + v2 tables)", LEGACY | V2),
        ("Itinerary including metadata", ITINERARY),
        ("Direction patterns including metadata", DIRECTION),
        ("All itinerary + direction patterns", PATTERNS),
        ("Timetable (patterns + trips + calendars)", TIMETABLE),
        ("All physical GTFS relations", names),
    ]
    for label, tables in scopes:
        old, new = total(b, tables), total(c, tables)
        lines.append(f"| {label} | {mib(old)} | {mib(new)} | {mib(old-new)} | {savings(old,new)} | "
                     f"{mib(old-total(empty['v1'],tables))} | {mib(new-total(empty['v2'],tables))} |")
    old, new = b["database_bytes"], c["database_bytes"]
    lines.append(f"| Entire PostgreSQL database | {mib(old)} | {mib(new)} | {mib(old-new)} | "
                 f"{savings(old,new)} | {mib(old-empty['v1']['database_bytes'])} | "
                 f"{mib(new-empty['v2']['database_bytes'])} |")
    lines += ["", "## Pattern footprint by component (MiB)",
              "| Component | v1 | v2 | Reduction |", "|---|---:|---:|---:|"]
    for field in COMPONENTS:
        old, new = total(b, PATTERNS, field), total(c, PATTERNS, field)
        lines.append(f"| {field} | {mib(old)} | {mib(new)} | {savings(old,new)} |")
    lines += ["", "## Physical timetable tables (MiB)",
              "| Table | v1 rows | v2 rows | v1 heap | v2 heap | v1 index | v2 index | "
              "v1 TOAST | v2 TOAST | v1 total | v2 total | Reduction |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for t in sorted(TIMETABLE):
        old, new = b["tables"][t], c["tables"][t]
        vals = [mib(x["heap_main_bytes"] + x["heap_aux_bytes"]) for x in (old, new)]
        for field in ("index_bytes", "toast_bytes", "total_bytes"):
            vals += [mib(x[field]) for x in (old, new)]
        lines.append(f"| {t} | {b['counts'][t]:,} | {c['counts'][t]:,} | " +
                     " | ".join(vals) + f" | {savings(old['total_bytes'],new['total_bytes'])} |")

    errors = []
    def check(ok, message):
        if not ok:
            errors.append(message)

    for v, data in loaded.items():
        for t in COUNTS:
            check(len(data["attempts"][t]) <= 1, f"{v}: multiple attempts in {t}")
        for t in ("stops", "routes", "itinerary_pattern_meta", "direction_pattern",
                  "direction_pattern_meta", "trips_compressed"):
            check(data["counts"][t] > 0, f"{v}: empty {t}")
        check(data["meta_stop_rows"] == data["logical_itinerary"]["rows"],
              f"{v}: itinerary metadata count differs from decoded rows")
    for t in COUNTS - LEGACY - V2:
        check(b["counts"][t] == c["counts"][t], f"Count mismatch: {t}")
    check(b["counts"]["itinerary_pattern"] > 0 and all(b["counts"][t] == 0 for t in V2),
          "v1 arm did not use legacy-only timing storage")
    check(c["counts"]["itinerary_pattern"] == 0 and all(c["counts"][t] > 0 for t in V2),
          "v2 arm did not use v2-only timing storage")
    dims = c["v2_dimensions"]
    check(dims["stops"] == c["counts"]["maple_v2_stop_unified"],
          "v2 structure stop count differs from unified stop rows")
    check(dims["timings"] == c["counts"]["maple_v2_trip_major"] == c["counts"]["itinerary_pattern_meta"],
          "v2 structure timing count differs from trip-major or metadata rows")
    check(dims["expanded"] == b["counts"]["itinerary_pattern"],
          "v2 expanded timing count differs from v1 physical itinerary rows")
    check(b["logical_itinerary"] == c["logical_itinerary"] and b["logical_itinerary"]["rows"] > 0,
          "Decoded itinerary rows or ordered timing digest differ")
    lines += ["", "## Validation",
              f"Decoded v1 itinerary rows: {b['logical_itinerary']['rows']:,}; "
              f"decoded v2 itinerary rows: {c['logical_itinerary']['rows']:,}.",
              f"v1 timing SHA-256: {b['logical_itinerary']['sha256']}",
              f"v2 timing SHA-256: {c['logical_itinerary']['sha256']}",
              "PASS: format isolation, shared timetable row counts and Gentian-view timing parity."
              if not errors else "FAIL: " + "; ".join(errors),
              "", "Artifacts: exact-byte table and index CSVs; per-column sums of pg_column_size "
              "(diagnostic only, not physical byte attribution); empty/loaded JSON snapshots; "
              "GTFS checksum and revision; Maple logs."]
    text = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(text)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text)
    assert not errors, errors


if __name__ == "__main__":
    command = sys.argv[1]
    if command == "prepare":
        prepare()
    elif command == "snapshot":
        snapshot(*sys.argv[2:])
    elif command == "report":
        report()
    else:
        raise SystemExit(f"Unknown command: {command}")
