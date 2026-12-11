\set ON_ERROR_STOP on
-- Run only in an empty disposable database. Minimal fixture for the migration
-- and reader contracts, independent of PostGIS and external GTFS downloads.
CREATE SCHEMA gtfs;
CREATE TABLE gtfs.ingested_static (
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    production boolean DEFAULT true, deleted boolean DEFAULT false,
    PRIMARY KEY (onestop_feed_id, attempt_id)
);
INSERT INTO gtfs.ingested_static VALUES
    ('a','old',true,false), ('a','new',true,false), ('b','new',true,false),
    ('a','retired',false,true);

CREATE TABLE gtfs.stops (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.stops VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.routes (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.routes VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.calendar (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.calendar VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.calendar_dates (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.calendar_dates VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.transfers (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.transfers VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.itinerary_pattern_meta (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.itinerary_pattern_meta VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.direction_pattern_meta (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.direction_pattern_meta VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.itinerary_pattern (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.itinerary_pattern VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.direction_pattern (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.direction_pattern VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.trips_compressed (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.trips_compressed VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.maple_v2_structure (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.maple_v2_structure VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.maple_v2_trip_major (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.maple_v2_trip_major VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.maple_v2_stop_unified (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.maple_v2_stop_unified VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.maple_v2_stop_metadata_reader (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.maple_v2_stop_metadata_reader VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.maple_v2_stop_columns_reader (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.maple_v2_stop_columns_reader VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
CREATE TABLE gtfs.itinerary_pattern_gentian (onestop_feed_id text, attempt_id text, gtfs_id text, chateau text, PRIMARY KEY(onestop_feed_id,attempt_id,gtfs_id));
INSERT INTO gtfs.itinerary_pattern_gentian VALUES ('a','old','same','old-chateau'),('a','new','same','new-chateau'),('b','new','same','new-chateau');
BEGIN;
\ir ../../migrations/2026-12-07-230000_source_ids/up.sql
COMMIT;
DO $$
DECLARE
    old_id integer;
    new_id integer;
    other_id integer;
    n text;
    observed bigint;
    v text;
BEGIN
    SELECT source_id INTO STRICT old_id FROM gtfs.source_registry WHERE onestop_feed_id='a' AND attempt_id='old';
    SELECT source_id INTO STRICT new_id FROM gtfs.source_registry WHERE onestop_feed_id='a' AND attempt_id='new';
    SELECT source_id INTO STRICT other_id FROM gtfs.source_registry WHERE onestop_feed_id='b' AND attempt_id='new';
    IF old_id=new_id OR old_id=other_id OR new_id=other_id OR
       (SELECT count(*) FROM gtfs.source_registry)<>4 THEN
        RAISE EXCEPTION 'Source identity collision or missing historical attempt';
    END IF;
    FOREACH n IN ARRAY ARRAY['stops','routes','calendar','calendar_dates','transfers','itinerary_pattern_meta','direction_pattern_meta','itinerary_pattern','direction_pattern','trips_compressed','maple_v2_structure','maple_v2_trip_major','maple_v2_stop_unified','maple_v2_stop_metadata_reader','maple_v2_stop_columns_reader','itinerary_pattern_gentian'] LOOP
        EXECUTE format('SELECT count(*) FROM gtfs.source_%I WHERE source_id=$1', n)
            INTO observed USING old_id;
        IF observed<>1 THEN RAISE EXCEPTION 'Source filter failed: %', n; END IF;
        EXECUTE format('SELECT chateau FROM gtfs.source_%I WHERE source_id=$1', n)
            INTO v USING new_id;
        IF v IS DISTINCT FROM 'new-chateau' THEN RAISE EXCEPTION 'Wrong row: %', n; END IF;
        EXECUTE format('SELECT count(*) FROM gtfs.source_%I', n) INTO observed;
        IF observed<>3 THEN RAISE EXCEPTION 'Coverage mismatch: %', n; END IF;
    END LOOP;
    INSERT INTO gtfs.ingested_static VALUES ('a','future',false,false);
    IF NOT EXISTS (SELECT 1 FROM gtfs.source_registry WHERE onestop_feed_id='a' AND attempt_id='future')
        THEN RAISE EXCEPTION 'Maple insert did not register source'; END IF;
    UPDATE gtfs.ingested_static SET deleted=true, production=false WHERE onestop_feed_id='a' AND attempt_id='old';
    IF (SELECT source_id FROM gtfs.source_registry WHERE onestop_feed_id='a' AND attempt_id='old') IS DISTINCT FROM old_id
        THEN RAISE EXCEPTION 'Cleanup changed source identity'; END IF;
    UPDATE gtfs.stops SET chateau='moved' WHERE onestop_feed_id='a' AND attempt_id='old';
    IF (SELECT chateau FROM gtfs.source_stops WHERE source_id=old_id) IS DISTINCT FROM 'moved'
        THEN RAISE EXCEPTION 'Chateau reassignment broke identity'; END IF;
    BEGIN
        INSERT INTO gtfs.ingested_static VALUES ('rollback','attempt',false,false);
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='rollback test';
    EXCEPTION WHEN SQLSTATE 'P0002' THEN NULL;
    END;
    IF EXISTS (SELECT 1 FROM gtfs.source_registry WHERE onestop_feed_id='rollback')
        THEN RAISE EXCEPTION 'Rolled-back attempt leaked source mapping'; END IF;
END $$;

BEGIN;
\ir ../../migrations/2026-12-07-230000_source_ids/down.sql
COMMIT;
DO $$
BEGIN
    IF to_regclass('gtfs.source_registry') IS NOT NULL OR (SELECT count(*) FROM gtfs.stops)<>3
        THEN RAISE EXCEPTION 'Rollback changed live data'; END IF;
END $$;
