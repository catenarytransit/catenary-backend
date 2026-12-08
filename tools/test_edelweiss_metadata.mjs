// Run against an isolated PostgreSQL engine; no production database is accessed.
// npm install --prefix /tmp/edelweiss-test @electric-sql/pglite@0.5.15
// PGLITE_MODULE=/tmp/edelweiss-test/node_modules/@electric-sql/pglite/dist/index.js \
//   node tools/test_edelweiss_metadata.mjs
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
const { PGlite } = await import(process.env.PGLITE_MODULE || '@electric-sql/pglite');
const db = new PGlite();
const source = await readFile(new URL('../src/edelweiss/motis_response.rs', import.meta.url), 'utf8');
const sql = source.match(/const METADATA_SQL: &str = r#"([\s\S]*?)"#;/)[1];
// Geometry is deliberately stubbed: these tests cover joins, import selection,
// index eligibility and whether serialization is skipped, not PostGIS itself.
await db.exec(`
CREATE SCHEMA gtfs;
CREATE TABLE geometry_calls (value text);
CREATE FUNCTION ST_AsGeoJSON(text, integer) RETURNS text LANGUAGE plpgsql AS $
BEGIN
    INSERT INTO geometry_calls VALUES ($1);
    IF $1 = 'must-not-serialize' THEN RAISE EXCEPTION 'unexpected shape serialization'; END IF;
    RETURN $1;
END $$;
CREATE TABLE gtfs.ingested_static (
    onestop_feed_id text, attempt_id text, production boolean,
    ingestion_successfully_finished boolean, ingesting_in_progress boolean,
    ingestion_errored boolean, deleted boolean, ingest_end_unix_time_ms bigint,
    PRIMARY KEY (onestop_feed_id, attempt_id)
);
CREATE TABLE gtfs.trips_compressed (
    chateau text, onestop_feed_id text, attempt_id text, trip_id text,
    route_id text, trip_short_name text, itinerary_pattern_id text, direction_id boolean,
    PRIMARY KEY (onestop_feed_id, attempt_id, trip_id)
);
CREATE INDEX trips_compressed_idx_chateau_id_trip_id ON gtfs.trips_compressed(chateau, trip_id);
CREATE TABLE gtfs.routes (
    chateau text, onestop_feed_id text, attempt_id text, route_id text,
    short_name text, long_name text, agency_id text, color text, text_color text, route_type smallint,
    PRIMARY KEY (onestop_feed_id, attempt_id, route_id)
);
CREATE INDEX idx_chateau_route ON gtfs.routes(chateau, route_id);
CREATE TABLE gtfs.agencies (
    chateau text, static_onestop_id text, attempt_id text, agency_id text,
    agency_name text, agency_url text,
    PRIMARY KEY (static_onestop_id, attempt_id, agency_id)
);
CREATE INDEX idx_agencies_chateau_agency_id ON gtfs.agencies(chateau, agency_id);
CREATE TABLE gtfs.itinerary_pattern_meta (
    onestop_feed_id text, attempt_id text, itinerary_pattern_id text,
    trip_headsign text, shape_id text, direction_pattern_id text,
    PRIMARY KEY (onestop_feed_id, attempt_id, itinerary_pattern_id)
);
CREATE TABLE gtfs.direction_pattern_meta (
    onestop_feed_id text, attempt_id text, direction_pattern_id text, gtfs_shape_id text,
    PRIMARY KEY (onestop_feed_id, attempt_id, direction_pattern_id)
);
CREATE TABLE gtfs.shapes (
    onestop_feed_id text, attempt_id text, shape_id text, linestring text, color text, text_color text,
    PRIMARY KEY (onestop_feed_id, attempt_id, shape_id)
);
ALTER TABLE gtfs.trips_compressed ADD COLUMN start_time integer, ADD COLUMN has_frequencies boolean, ADD COLUMN frequencies bytea;
ALTER TABLE gtfs.itinerary_pattern_meta ADD COLUMN timezone text;
CREATE TABLE gtfs.itinerary_pattern (
    onestop_feed_id text, attempt_id text, itinerary_pattern_id text,
    stop_sequence integer, gtfs_stop_sequence bigint, departure_time_since_start integer,
    PRIMARY KEY (onestop_feed_id, attempt_id, itinerary_pattern_id, stop_sequence)
);
CREATE TABLE gtfs.maple_v2_trip_major (
    onestop_feed_id text, attempt_id text, structure_id text, timing_index integer,
    itinerary_pattern_id text, byte_width integer, payload bytea,
    exception_indices integer[], exception_departures integer[],
    PRIMARY KEY (onestop_feed_id, attempt_id, structure_id, timing_index),
    UNIQUE (onestop_feed_id, attempt_id, itinerary_pattern_id)
);
CREATE TABLE gtfs.maple_v2_stop_unified (
    onestop_feed_id text, attempt_id text, structure_id text, stop_index integer,
    gtfs_stop_sequence bigint,
    PRIMARY KEY (onestop_feed_id, attempt_id, structure_id, stop_index)
);
CREATE FUNCTION gtfs.maple_v2_primary(data bytea, byte_width integer, idx integer)
RETURNS integer LANGUAGE SQL IMMUTABLE STRICT AS $$
    SELECT (get_byte(data, idx * byte_width)::bigint
         + (get_byte(data, idx * byte_width + 1)::bigint << 8)
         + CASE WHEN byte_width = 4 THEN
             (get_byte(data, idx * byte_width + 2)::bigint << 16)
           + (get_byte(data, idx * byte_width + 3)::bigint << 24)
           ELSE 0 END)::integer
$$;
INSERT INTO gtfs.ingested_static VALUES
    ('feed', 'old', false, true, false, false, false, 1),
    ('feed', 'current', true, true, false, false, false, 2),
    ('feed', 'incomplete', false, false, true, false, false, 3),
    ('other-feed', 'current', true, true, false, false, false, 1),
    ('elsewhere', 'current', true, true, false, false, false, 5);
INSERT INTO gtfs.trips_compressed VALUES
    ('metro', 'feed', 'old', 'old-T', 'R', 'old trip', 'P', false),
    ('metro', 'feed', 'current', 'T', 'R', 'current trip', 'P', true),
    ('metro', 'feed', 'incomplete', 'incomplete-T', 'R', 'unfinished trip', 'P', false),
    ('metro', 'other-feed', 'current', 'legacy-T', 'legacy-R', 'collision trip', 'P', false),
    ('different-chateau', 'elsewhere', 'current', 'T', 'R', 'wrong chateau', 'P', false);
INSERT INTO gtfs.routes VALUES
    ('metro', 'feed', 'old', 'old-R', 'old route', NULL, 'A', '000000', NULL, 2),
    ('metro', 'feed', 'current', 'R', 'current route', NULL, 'A', '123456', NULL, 2),
    ('metro', 'feed', 'incomplete', 'incomplete-R', 'unfinished route', NULL, 'A', NULL, NULL, 2),
    ('metro', 'other-feed', 'current', 'legacy-R', 'collision route', NULL, 'A', 'ffffff', NULL, 3),
    ('different-chateau', 'elsewhere', 'current', 'R', 'wrong chateau', NULL, 'A', NULL, NULL, 3);
INSERT INTO gtfs.agencies VALUES
    ('metro', 'feed', 'old', 'old-A', 'old agency', NULL),
    ('metro', 'feed', 'current', 'A', 'correct agency', NULL),
    ('metro', 'other-feed', 'current', 'legacy-A', 'collision agency', NULL);
INSERT INTO gtfs.itinerary_pattern_meta VALUES
    ('feed', 'old', 'P', 'old headsign', 'S', 'D'),
    ('feed', 'current', 'P', 'correct headsign', 'S', 'D'),
    ('other-feed', 'current', 'P', 'collision headsign', 'S', 'D');
INSERT INTO gtfs.direction_pattern_meta VALUES ('feed', 'current', 'D', 'fallback');
INSERT INTO gtfs.shapes VALUES
    ('feed', 'old', 'S', 'old shape', 'old color', NULL),
    ('feed', 'current', 'S', 'correct shape', 'abcdef', NULL),
    ('feed', 'current', 'fallback', 'fallback shape', 'fedcba', NULL),
    ('other-feed', 'current', 'S', 'collision shape', NULL, NULL);
INSERT INTO gtfs.itinerary_pattern VALUES
    ('feed', 'old', 'P', 0, 90, 999),
    ('feed', 'current', 'P', 0, 100, 999),
    ('other-feed', 'current', 'P', 0, 42, NULL),
    ('other-feed', 'current', 'P', 1, 45, 33);
INSERT INTO gtfs.maple_v2_trip_major VALUES
    ('feed', 'current', 'structure', 0, 'P', 2, decode('1e007800','hex'), ARRAY[]::integer[], ARRAY[]::integer[]);
INSERT INTO gtfs.maple_v2_stop_unified VALUES
    ('feed', 'current', 'structure', 1, 15),
    ('feed', 'current', 'structure', 0, 10);
`);
// Positional rows match postgres::Row in Rust; retain duplicate column names.
async function query(feed = 'feed', trip = 'T', route = 'R', detailed = true) {
    return (await db.query(sql, ['metro', [feed], ['compiled-gone'], [trip], [route], detailed],
        { rowMode: 'array' })).rows;
}
let rows = await query();
assert.equal(rows.length, 1);
assert.deepEqual(rows[0].slice(0, 8), [
    'feed', 'compiled-gone', 'T', 'R', 'current route', null, 'current trip', 'correct headsign',
]);
assert.equal(rows[0][9], 'correct agency');
assert.equal(rows[0][15], 'correct shape');
assert.equal(rows[0][16], 'abcdef');
assert.deepEqual(rows[0][24].map(Number), [10, 15]);
assert.equal(rows[0][25], 30);
console.log('PASS: direct public lookup and exact shape provenance');
rows = await query('renamed-feed');
assert.equal(rows.length, 1);
assert.equal(rows[0][6], 'current trip'); // compiled feed does not select metadata
assert.equal(rows[0][4], 'current route');
assert.equal(rows[0][9], 'correct agency');
assert.deepEqual(rows[0][24].map(Number), [10, 15]);
assert.equal(rows[0][25], 30);
console.log('PASS: chateau/GTFS ID fallback after feed identity changes');
rows = await query('feed', 'removed-trip');
assert.equal(rows.length, 1);
assert.equal(rows[0][4], 'current route');
assert.equal(rows[0][6], null);
assert.deepEqual(rows[0][24], []);
assert.equal(rows[0][25], null);
assert.equal(rows[0][9], 'correct agency');
console.log('PASS: missing trip retains route fallback');
rows = await query('feed', 'T', '');
assert.equal(rows[0][3], 'R');
assert.equal(rows[0][4], 'current route');
console.log('PASS: trip supplies missing public route ID');
await db.exec(`UPDATE gtfs.shapes SET linestring = NULL WHERE onestop_feed_id = 'feed' AND attempt_id = 'current' AND shape_id = 'S'`);
assert.equal((await query())[0][15], 'fallback shape');
console.log('PASS: direction shape fallback');
await db.exec(`UPDATE gtfs.shapes SET linestring = 'must-not-serialize' WHERE onestop_feed_id = 'feed' AND attempt_id = 'current'`);
rows = await query('feed', 'T', 'R', false);
assert.equal(rows[0][15], null);
assert.equal(rows[0][16], 'abcdef');
console.log('PASS: non-detailed results skip serialization and retain shape colors');
const many = await db.query(sql, ['metro', ['feed', 'feed'], ['a', 'b'], ['T', 'T'], ['R', 'R'], false], { rowMode: 'array' });
assert.equal(many.rows.length, 2);
assert.deepEqual(many.rows.map(r => r[1]).sort(), ['a', 'b']);
assert.ok(many.rows.every(r => r[24].map(Number).join(',') === '10,15' && r[25] === 30));
console.log('PASS: compiled response identities remain distinct');
// Multiple distinct trips sharing one pattern must serialize its geometry once.
await db.exec(`UPDATE gtfs.shapes SET linestring = 'correct shape' WHERE onestop_feed_id = 'feed' AND attempt_id = 'current' AND shape_id = 'S';
INSERT INTO gtfs.trips_compressed (chateau,onestop_feed_id,attempt_id,trip_id,route_id,itinerary_pattern_id)
VALUES ('metro','feed','current','T2','R','P');
TRUNCATE geometry_calls;`);
const shared = await db.query(sql, ['metro', ['feed','feed'], ['a','b'], ['T','T2'], ['R','R'], true], { rowMode: 'array' });
assert.equal(shared.rows.length, 2);
assert.ok(shared.rows.every(r => r[15] === 'correct shape'));
assert.equal(Number((await db.query('SELECT count(*) AS n FROM geometry_calls')).rows[0].n), 1);
await db.exec('TRUNCATE geometry_calls');
await query('feed', 'T', 'R', false);
assert.equal(Number((await db.query('SELECT count(*) AS n FROM geometry_calls')).rows[0].n), 0);
console.log('PASS: shared pattern serialized once, non-detailed never serialized');
// The matching feed exists in a different chateau; it must never win.
rows = await query('elsewhere', 'T', 'R', false);
assert.equal(rows[0][6], 'current trip');
assert.equal(rows[0][4], 'current route');
console.log('PASS: chateau is mandatory; compiled feed is ignored');
await db.exec("UPDATE gtfs.maple_v2_trip_major SET exception_indices=ARRAY[0], exception_departures=ARRAY[NULL]::integer[]");
assert.equal((await query('feed', 'T', 'R', false))[0][25], null);
await db.exec("UPDATE gtfs.maple_v2_trip_major SET exception_departures=ARRAY[17]");
assert.equal((await query('feed', 'T', 'R', false))[0][25], 17);
console.log('PASS: first-departure sparse exceptions, including NULL');
// Populate unrelated rows so the normal cost-based planner has a reason to
// choose index probes. No enable_seqscan override for this regression.
await db.exec(`
INSERT INTO gtfs.itinerary_pattern SELECT 'noise', 'current', 'P'||g, 0, 1, 0 FROM generate_series(1,30000) g;
INSERT INTO gtfs.maple_v2_trip_major SELECT 'noise','current','S'||g,0,'P'||g,2,decode('0000','hex'),ARRAY[]::integer[],ARRAY[]::integer[] FROM generate_series(1,30000) g;
INSERT INTO gtfs.maple_v2_stop_unified SELECT 'noise','current','S'||g,0,1 FROM generate_series(1,30000) g;
INSERT INTO gtfs.trips_compressed (chateau,onestop_feed_id,attempt_id,trip_id) SELECT 'metro','noise','current','T'||g FROM generate_series(1,30000) g;
INSERT INTO gtfs.routes (chateau,onestop_feed_id,attempt_id,route_id) SELECT 'metro','noise','current','R'||g FROM generate_series(1,30000) g;
ANALYZE;
`);
const planResult = await db.query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql,
    ['metro', ['feed'], ['a'], ['T'], ['R'], false]);
const nodes = [];
function visit(x) {
    if (!x || typeof x !== 'object') return;
    if (x['Node Type']) nodes.push(x);
    for (const v of Object.values(x)) visit(v);
}
visit(planResult.rows);
const legacy = nodes.filter(n => n['Relation Name'] === 'itinerary_pattern');
assert.ok(legacy.length && legacy.every(n => n['Actual Loops'] === 0), 'legacy heap must not execute for Maple v2');
for (const relation of ['maple_v2_trip_major','maple_v2_stop_unified','trips_compressed','routes']) {
    assert.ok(nodes.some(n => n['Relation Name'] === relation && /Index/.test(n['Node Type']) && n['Actual Loops'] > 0), 'missing executed index probe: '+relation);
}
// A London-like skew: all noise trips/routes belong to the same chateau.
 // Check both an absent public ID and a batch sharing route and stop structure.
const missingPlan = await db.query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql,
    ['metro', ['feed'], ['a'], ['missing-trip'], ['missing-route'], false]);
nodes.length = 0;
visit(missingPlan.rows);
for (const relation of ['trips_compressed','routes']) {
    assert.ok(nodes.some(n => n['Relation Name'] === relation && /Index/.test(n['Node Type']) && n['Actual Loops'] > 0), 'missing-ID lookup must use index: '+relation);
    assert.ok(!nodes.some(n => n['Relation Name'] === relation && n['Node Type'] === 'Seq Scan' && n['Actual Loops'] > 0), 'missing-ID lookup scanned heap: '+relation);
}
await db.exec(`
INSERT INTO gtfs.maple_v2_trip_major VALUES
 ('feed','current','structure',1,'P2',2,decode('28007800','hex'),ARRAY[]::integer[],ARRAY[]::integer[]);
INSERT INTO gtfs.trips_compressed (chateau,onestop_feed_id,attempt_id,trip_id,route_id,itinerary_pattern_id)
 VALUES ('metro','feed','current','T3','R','P2');
`);
const sharedStructurePlan = await db.query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql,
    ['metro', ['feed','feed','feed'], ['a','b','c'], ['T','T','T3'], ['R','R','R'], false]);
nodes.length = 0;
visit(sharedStructurePlan.rows);
for (const relation of ['routes','maple_v2_stop_unified','agencies']) {
    const scans = nodes.filter(n => n['Relation Name'] === relation && n['Actual Loops'] > 0);
    assert.ok(scans.length && scans.every(n => n['Actual Loops'] === 1), 'shared key should be probed once: '+relation);
}
const sharedStructureRows = await db.query(sql,
    ['metro', ['feed','feed'], ['a','b'], ['T','T3'], ['R','R'], false], {rowMode:'array'});
assert.equal(sharedStructureRows.rows.length,2);
assert.ok(sharedStructureRows.rows.every(r => r[24].map(Number).join(',') === '10,15'));
assert.deepEqual(sharedStructureRows.rows.map(r => r[25]).sort((a,b)=>a-b), [17,40]);
console.log('PASS: missing public IDs and one probe per shared route, agency and stop structure');
await db.exec('DROP TABLE gtfs.ingested_static');
const legacyPlan = await db.query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql,
    ['metro', ['other-feed'], ['a'], ['legacy-T'], ['legacy-R'], false]);
nodes.length = 0;
visit(legacyPlan.rows);
assert.ok(nodes.some(n => n['Relation Name'] === 'itinerary_pattern' && /Index/.test(n['Node Type']) && n['Actual Loops'] > 0));
assert.ok(nodes.filter(n => n['Relation Name'] === 'maple_v2_stop_unified').every(n => n['Actual Loops'] === 0));
console.log('PASS: normal planner indexed probes and mutually exclusive physical storage branches');
await db.close();
