\set ON_ERROR_STOP on
-- Empty disposable database. Exercise the exact operator scripts, including
-- bounded commits, concurrent index creation, and physical cutover.
CREATE SCHEMA gtfs;
CREATE TABLE gtfs.source_registry (
    source_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK(source_id>0),
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    UNIQUE(onestop_feed_id,attempt_id)
);
CREATE FUNCTION gtfs.ensure_source_id(p_feed text,p_attempt text)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE result integer;
BEGIN
    INSERT INTO gtfs.source_registry(onestop_feed_id,attempt_id)
    VALUES(p_feed,p_attempt) ON CONFLICT DO NOTHING;
    SELECT source_id INTO STRICT result FROM gtfs.source_registry
    WHERE onestop_feed_id=p_feed AND attempt_id=p_attempt;
    RETURN result;
END $$;
CREATE TABLE gtfs.trips_compressed (
    onestop_feed_id text NOT NULL, trip_id text NOT NULL, attempt_id text NOT NULL,
    service_id text NOT NULL, trip_short_name text, direction_id boolean, block_id text,
    wheelchair_accessible smallint NOT NULL, bikes_allowed smallint NOT NULL,
    chateau text NOT NULL, frequencies bytea, has_frequencies boolean NOT NULL,
    itinerary_pattern_id text NOT NULL, route_id text NOT NULL,
    start_time oid NOT NULL DEFAULT 0,
    PRIMARY KEY(onestop_feed_id,attempt_id,trip_id)
);
CREATE INDEX trips_compressed_chateau_and_itin_pattern
ON gtfs.trips_compressed(chateau,itinerary_pattern_id);
CREATE INDEX trips_compressed_idx_chateau_id_trip_id
ON gtfs.trips_compressed(chateau,trip_id);
CREATE VIEW gtfs.source_trips_compressed AS
SELECT s.source_id,t.* FROM gtfs.trips_compressed t
JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id);
CREATE VIEW gtfs.write_source_trips_compressed AS
SELECT s.source_id, t.trip_id, t.service_id, t.trip_short_name, t.direction_id, t.block_id, t.wheelchair_accessible, t.bikes_allowed, t.chateau, t.frequencies, t.has_frequencies, t.itinerary_pattern_id, t.route_id, t.start_time
FROM gtfs.trips_compressed t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_trips_compressed_insert AS ON INSERT TO gtfs.write_source_trips_compressed
DO INSTEAD INSERT INTO gtfs.trips_compressed (onestop_feed_id, attempt_id, trip_id, service_id, trip_short_name, direction_id, block_id, wheelchair_accessible, bikes_allowed, chateau, frequencies, has_frequencies, itinerary_pattern_id, route_id, start_time)
SELECT s.onestop_feed_id, s.attempt_id, NEW.trip_id, NEW.service_id, NEW.trip_short_name, NEW.direction_id, NEW.block_id, NEW.wheelchair_accessible, NEW.bikes_allowed, NEW.chateau, NEW.frequencies, NEW.has_frequencies, NEW.itinerary_pattern_id, NEW.route_id, NEW.start_time
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

ALTER VIEW gtfs.write_source_trips_compressed ALTER COLUMN start_time SET DEFAULT 0;
SELECT gtfs.ensure_source_id('a','old');
SELECT gtfs.ensure_source_id('a','new');
INSERT INTO gtfs.trips_compressed VALUES
    ('a','same','old','old-service',NULL,NULL,NULL,0,0,'metro',NULL,false,'p','r',42),
    ('a','same','new','new-service','name',true,'block',1,2,'metro',decode('0102','hex'),true,'p','r',43),
    ('orphan','same','retained','service',NULL,false,NULL,0,0,'metro',NULL,false,'p','r',44);
\ir ../../scripts/source_id_physical_maintenance.sql
BEGIN;
\ir ../../migrations/2026-12-08-195500_trips_compressed_source_id/up.sql
COMMIT;
-- Direct old writer and numeric Maple interface both register/fill the ID.
INSERT INTO gtfs.trips_compressed VALUES
    ('future','same','attempt','future-service',NULL,NULL,NULL,0,0,'metro',NULL,false,'p','r',45);
-- Maple reserves a source in a separate SQL statement before writing.
-- A newly inserted registry row is not visible to the compatibility rule's
-- registry lookup in the same statement snapshot.
SELECT gtfs.ensure_source_id('a','incoming') AS incoming_source_id \gset
INSERT INTO gtfs.write_source_trips_compressed
VALUES (:'incoming_source_id'::integer,'same','service',NULL::text,NULL::boolean,NULL::text,
    0::smallint,0::smallint,'metro',NULL::bytea,false,'p','r',46::oid);
-- Fail at the writer boundary, before capturing a potentially incomplete
-- parity baseline or running any migration scripts.
DO $precutover$
BEGIN
    IF (SELECT count(*) FROM gtfs.trips_compressed)<>5 THEN
        RAISE EXCEPTION 'Expected five trips before backfill, got %',
            (SELECT count(*) FROM gtfs.trips_compressed);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM gtfs.trips_compressed t JOIN gtfs.source_registry s
        ON t.source_id=s.source_id AND t.onestop_feed_id=s.onestop_feed_id
            AND t.attempt_id=s.attempt_id
        WHERE s.onestop_feed_id='a' AND s.attempt_id='incoming'
            AND t.trip_id='same' AND t.start_time=46::oid
    ) THEN
        RAISE EXCEPTION 'Pre-cutover numeric writer failed to insert exact source trip';
    END IF;
END $precutover$;
CREATE TEMP TABLE expected AS SELECT * FROM gtfs.legacy_trips_compressed;
\set batch_size 2
\ir ../../scripts/source_id_trips_compressed_backfill.sql
\ir ../../scripts/source_id_trips_compressed_backfill.sql
-- Exercise actual Diesel SQL as autocommit statements, including existing indexes.
\ir ../../migrations/2026-12-14-235000_trips_compressed_source_trip_index/up.sql
\ir ../../migrations/2026-12-14-235001_trips_compressed_source_itinerary_index/up.sql
\ir ../../migrations/2026-12-14-235000_trips_compressed_source_trip_index/up.sql
\ir ../../migrations/2026-12-14-235001_trips_compressed_source_itinerary_index/up.sql
\ir ../../migrations/2026-12-14-235002_trips_compressed_numeric_index_check/up.sql
\ir ../../scripts/source_id_trips_compressed_verify.sql
\ir ../../scripts/source_id_trips_compressed_verify.sql
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM gtfs.trips_compressed t
        LEFT JOIN gtfs.source_registry s ON s.source_id=t.source_id
        WHERE s.onestop_feed_id IS DISTINCT FROM t.onestop_feed_id
           OR s.attempt_id IS DISTINCT FROM t.attempt_id) THEN
        RAISE EXCEPTION 'Wrong source mapping';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint
        WHERE conname IN ('source_registry_trip_mapping_key','trips_compressed_exact_source_fk','trips_compressed_source_id_fk')) THEN
        RAISE EXCEPTION 'Reader readiness unexpectedly installed a constraint';
    END IF;
END $$;
\ir ../../scripts/source_id_trips_compressed_reader_preflight.sql
\ir source_trips_compressed_reader_parity.sql
\ir ../../scripts/source_id_trips_compressed_prepare_cutover.sql
\ir ../../scripts/source_id_trips_compressed_prepare_cutover.sql
\set confirm DROP_LEGACY_TRIP_IDS
\ir ../../scripts/source_id_trips_compressed_cutover.sql
\ir ../../scripts/source_id_trips_compressed_reader_preflight.sql
\ir source_trips_compressed_reader_parity.sql
DO $$
DECLARE src integer; n bigint;
BEGIN
    IF EXISTS ((SELECT * FROM expected EXCEPT ALL SELECT * FROM gtfs.legacy_trips_compressed)
        UNION ALL (SELECT * FROM gtfs.legacy_trips_compressed EXCEPT ALL SELECT * FROM expected)) THEN
        RAISE EXCEPTION 'Payload/identity parity failure';
    END IF;
    IF (SELECT count(*) FROM gtfs.trips_compressed)<>5 THEN
        RAISE EXCEPTION 'Post-cutover trip count mismatch: expected five, got %',
            (SELECT count(*) FROM gtfs.trips_compressed);
    END IF;
    IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.trips_compressed'::regclass
           AND attname IN ('onestop_feed_id','attempt_id') AND NOT attisdropped)
       OR NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass
           AND contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (source_id, trip_id)')
       OR to_regclass('gtfs.trips_compressed_chateau_and_itin_pattern') IS NULL
       OR to_regclass('gtfs.trips_compressed_idx_chateau_id_trip_id') IS NULL THEN
        RAISE EXCEPTION 'Physical schema/index mismatch';
    END IF;
    src:=gtfs.ensure_source_id('a','post-cutover');
    INSERT INTO gtfs.write_source_trips_compressed(source_id,trip_id,service_id,
        wheelchair_accessible,bikes_allowed,chateau,has_frequencies,itinerary_pattern_id,route_id)
    VALUES(src,'same','service',0,0,'metro',false,'p','r');
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>1 OR NOT EXISTS (SELECT 1 FROM gtfs.trips_compressed WHERE source_id=src AND start_time=0) THEN
        RAISE EXCEPTION 'Numeric writer lost row or default';
    END IF;
    BEGIN
        INSERT INTO gtfs.write_source_trips_compressed VALUES(src,'same','service',NULL,NULL,NULL,0,0,'metro',NULL,false,'p','r',46);
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='Duplicate numeric key accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO gtfs.write_source_trips_compressed VALUES(-1,'bad','service',NULL,NULL,NULL,0,0,'metro',NULL,false,'p','r',46);
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='Unregistered source accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    n:=gtfs.source_set_chateau('trips_compressed',ARRAY[src],'moved');
    IF n<>1 OR (SELECT chateau FROM gtfs.trips_compressed WHERE source_id=src)<>'moved' THEN
        RAISE EXCEPTION 'Source-specific reassignment failure';
    END IF;
    n:=gtfs.source_delete_rows('trips_compressed',ARRAY[src]);
    IF n<>1 OR EXISTS (SELECT 1 FROM gtfs.trips_compressed WHERE source_id=src)
       OR (SELECT count(*) FROM gtfs.trips_compressed)<>5 THEN
        RAISE EXCEPTION 'Source-specific cleanup failure';
    END IF;
    IF gtfs.source_reconcile_legacy_table('trips_compressed')<>0 THEN
        RAISE EXCEPTION 'Numeric reconciliation should be a no-op';
    END IF;
END $$;
