// Run against an isolated PostgreSQL engine; no production database is accessed.
// npm install --prefix /tmp/edelweiss-test @electric-sql/pglite@0.5.15
// PGLITE_MODULE=/tmp/edelweiss-test/node_modules/@electric-sql/pglite/dist/index.js \
//   node tools/test_edelweiss_metadata.mjs
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
const { PGlite } = await import(process.env.PGLITE_MODULE || '@electric-sql/pglite');
const db = new PGlite();
const source = await readFile(new URL('../src/edelweiss/motis_response.rs', import.meta.url), 'utf8');
const extract = name => source.match(new RegExp('const '+name+': &str = r#"([\\s\\S]*?)"#;'))[1];
const trips = extract('METADATA_SQL');
const routes = extract('METADATA_ROUTE_SQL');
const agencies = extract('METADATA_AGENCY_SQL');
const patterns = extract('METADATA_PATTERN_SQL');
const directions = extract('METADATA_DIRECTION_SQL');
const colors = extract('METADATA_COLOR_SQL');
const timing = extract('METADATA_TIMING_SQL');
const shapes = extract('METADATA_SHAPE_SQL');
// Geometry is deliberately stubbed: these tests cover joins, import selection,
// index eligibility and whether serialization is skipped, not PostGIS itself.
await db.exec(`
CREATE SCHEMA gtfs;
CREATE TABLE geometry_calls (value text);
CREATE FUNCTION ST_AsGeoJSON(text, integer) RETURNS text LANGUAGE plpgsql AS $$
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
CREATE TABLE gtfs.source_registry (
    source_id integer PRIMARY KEY, onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    UNIQUE (onestop_feed_id, attempt_id)
);
INSERT INTO gtfs.source_registry VALUES
    (1,'feed','old'), (2,'feed','current'), (3,'feed','incomplete'),
    (4,'other-feed','current'), (5,'elsewhere','current'), (6,'noise','current');
CREATE TABLE gtfs.trips_compressed (
    chateau text, source_id integer REFERENCES gtfs.source_registry, trip_id text,
    route_id text, trip_short_name text, itinerary_pattern_id text, direction_id boolean,
    PRIMARY KEY (source_id, trip_id)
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
    ('metro', 1, 'old-T', 'R', 'old trip', 'P', false),
    ('metro', 2, 'T', 'R', 'current trip', 'P', true),
    ('metro', 3, 'incomplete-T', 'R', 'unfinished trip', 'P', false),
    ('metro', 4, 'legacy-T', 'legacy-R', 'collision trip', 'P', false),
    ('different-chateau', 5, 'T', 'R', 'wrong chateau', 'P', false);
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

await db.exec(`
ALTER TABLE gtfs.itinerary_pattern_meta ADD COLUMN chateau text DEFAULT 'metro';
ALTER TABLE gtfs.direction_pattern_meta ADD COLUMN chateau text DEFAULT 'metro';
ALTER TABLE gtfs.shapes ADD COLUMN chateau text DEFAULT 'metro';
CREATE INDEX ON gtfs.itinerary_pattern_meta(chateau, itinerary_pattern_id);
CREATE INDEX ON gtfs.direction_pattern_meta(chateau, direction_pattern_id);
CREATE INDEX ON gtfs.shapes(chateau, shape_id);
-- Public IDs are unique in this fixture's chateau; overlapping imports
-- outside it must not contaminate the presentation rows.
UPDATE gtfs.itinerary_pattern_meta SET chateau='different-chateau' WHERE attempt_id='old' OR onestop_feed_id='other-feed';
UPDATE gtfs.shapes SET chateau='different-chateau' WHERE attempt_id='old' OR onestop_feed_id='other-feed';
`);
const query = async (text, params) => (await db.query(text, params, {rowMode:'array'})).rows;
const hit = (await query(trips, ['metro',['T','T','removed']]))[0];
assert.deepEqual(hit.slice(0,7), ['T','feed','current','R','current trip','P',true]);
assert.equal((await query(trips,['metro',['removed']])).length,0);
const route = (await query(routes,['metro',['R']]))[0];
assert.deepEqual(route.slice(0,5), ['R','current route',null,'A','123456']);
assert.deepEqual((await query(agencies,['metro',['A']]))[0].slice(0,2),['A','correct agency']);
assert.deepEqual((await query(patterns,['metro',['P']]))[0],['P','correct headsign',null,'S','D']);
assert.deepEqual((await query(directions,['metro',['D']]))[0],['D','fallback']);
assert.deepEqual((await query(colors,['metro',['S']]))[0],['S','abcdef',null]);
assert.equal(Number((await db.query('SELECT count(*) AS n FROM geometry_calls')).rows[0].n),0);
let rows = await query(timing, [['feed','other-feed'],['current','current'],['P','P']]);
let v2=rows.find(r=>r[0]==='feed'), legacy=rows.find(r=>r[0]==='other-feed');
assert.deepEqual(v2[3].map(Number), [10,15]); assert.equal(v2[4],30);
assert.deepEqual(legacy[3].map(Number), [42,45]); assert.equal(legacy[4],null);
await db.exec("UPDATE gtfs.maple_v2_trip_major SET exception_indices=ARRAY[0], exception_departures=ARRAY[NULL]::integer[]");
assert.equal((await query(timing,[['feed'],['current'],['P']]))[0][4],null);
await db.exec("UPDATE gtfs.maple_v2_trip_major SET exception_departures=ARRAY[17]");
assert.equal((await query(timing,[['feed'],['current'],['P']]))[0][4],17);
rows=await query(shapes,['metro',['S','S'],['fallback','fallback'],true]);
assert.equal(rows.find(r=>r[0]==='S')[3],'correct shape');
assert.equal(rows.find(r=>r[0]==='fallback')[3],null);
assert.equal(Number((await db.query('SELECT count(*) AS n FROM geometry_calls')).rows[0].n),1);
await db.exec("TRUNCATE geometry_calls; UPDATE gtfs.shapes SET linestring=NULL WHERE chateau='metro' AND shape_id='S'");
rows=await query(shapes,['metro',['S'],['fallback'],true]);
assert.equal(rows.find(r=>r[0]==='fallback')[3],'fallback shape');
await db.exec("TRUNCATE geometry_calls; UPDATE gtfs.shapes SET linestring='must-not-serialize' WHERE chateau='metro'");
rows=await query(shapes,['metro',['S'],['fallback'],false]);
assert.ok(rows.every(r=>r[3]===null));
assert.deepEqual((await query(colors,['metro',['S']]))[0],['S','abcdef',null]);
assert.equal(rows.find(r=>r[0]==='S')[1],'abcdef');
assert.equal(Number((await db.query('SELECT count(*) AS n FROM geometry_calls')).rows[0].n),0);
await db.exec('DROP TABLE gtfs.ingested_static');
assert.equal((await query(trips,['metro',['T']]))[0][4],'current trip');
console.log('PASS: raw chateau presentation, missing-trip fallback, timing provenance, sparse exceptions, geometry deduplication and fallback');

await db.exec(`
INSERT INTO gtfs.trips_compressed (chateau,source_id,trip_id) SELECT 'metro',6,'noise-'||g FROM generate_series(1,30000) g;
INSERT INTO gtfs.routes (chateau,onestop_feed_id,attempt_id,route_id) SELECT 'metro','noise','current','noise-'||g FROM generate_series(1,30000) g;
INSERT INTO gtfs.itinerary_pattern_meta (chateau,onestop_feed_id,attempt_id,itinerary_pattern_id) SELECT 'metro','noise','current','noise-'||g FROM generate_series(1,30000) g;
INSERT INTO gtfs.direction_pattern_meta (chateau,onestop_feed_id,attempt_id,direction_pattern_id) SELECT 'metro','noise','current','noise-'||g FROM generate_series(1,30000) g;
INSERT INTO gtfs.shapes (chateau,onestop_feed_id,attempt_id,shape_id) SELECT 'metro','noise','current','noise-'||g FROM generate_series(1,30000) g;
INSERT INTO gtfs.itinerary_pattern SELECT 'noise','current','P'||g,0,1,0 FROM generate_series(1,30000) g;
INSERT INTO gtfs.maple_v2_trip_major SELECT 'noise','current','S'||g,0,'P'||g,2,decode('0000','hex'),ARRAY[]::integer[],ARRAY[]::integer[] FROM generate_series(1,30000) g;
INSERT INTO gtfs.maple_v2_stop_unified SELECT 'noise','current','S'||g,0,1 FROM generate_series(1,30000) g;
ANALYZE;
`);
async function plan(text, params) {
    const result = await db.query('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+text, params);
    const nodes=[];
    function walk(v) {
        if(!v || typeof v !== 'object') return;
        if(v['Node Type']) nodes.push(v);
        for(const child of Object.values(v)) walk(child);
    }
    walk(result.rows);
    return nodes;
}
function indexed(nodes, relations) {
    for(const relation of relations) {
        assert.ok(nodes.some(n=>n['Relation Name']===relation && /Index/.test(n['Node Type']) && n['Actual Loops']>0), 'missing index probe: '+relation);
        assert.ok(!nodes.some(n=>n['Relation Name']===relation && n['Node Type']==='Seq Scan' && n['Actual Loops']>0), 'unexpected heap scan: '+relation);
    }
}
for (const [sql,relation,id] of [
    [trips,'trips_compressed','T'], [routes,'routes','R'],
    [patterns,'itinerary_pattern_meta','P'], [directions,'direction_pattern_meta','D'],
    [colors,'shapes','S']
]) {
    indexed(await plan(sql,['metro',[id]]),[relation]);
    indexed(await plan(sql,['metro',['missing']]),[relation]);
}
indexed(await plan(shapes,['metro',['S'],['fallback'],false]), ['shapes']);
const v2Plan=await plan(timing,[['feed'],['current'],['P']]);
indexed(v2Plan,['maple_v2_trip_major','maple_v2_stop_unified']);
assert.ok(v2Plan.filter(n=>n['Relation Name']==='itinerary_pattern').every(n=>n['Actual Loops']===0));
const legacyPlan=await plan(timing,[['other-feed'],['current'],['P']]);
indexed(legacyPlan,['itinerary_pattern']);
assert.ok(legacyPlan.filter(n=>n['Relation Name']==='maple_v2_stop_unified').every(n=>n['Actual Loops']===0));
console.log('PASS: indexed raw probes with 30,000 unrelated same-chateau rows and exclusive timing branches');
await db.close();

