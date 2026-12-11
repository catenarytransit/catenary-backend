-- Expand only: no row rewrite, new index or backfill on timetable tables.
-- The identity is a feed *attempt*, never a mutable chateau or a bare GTFS ID.
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE gtfs.source_registry (
    source_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (source_id > 0),
    onestop_feed_id text NOT NULL,
    attempt_id text NOT NULL,
    UNIQUE (onestop_feed_id, attempt_id)
);

-- Serialize the small metadata backfill with Maple's attempt registration.
-- Existing timetable readers keep running; fail quickly if ingestion holds
-- this lock instead of waiting behind a large import.
LOCK TABLE gtfs.ingested_static IN SHARE ROW EXCLUSIVE MODE;

INSERT INTO gtfs.source_registry (onestop_feed_id, attempt_id)
SELECT onestop_feed_id, attempt_id FROM gtfs.ingested_static
ORDER BY onestop_feed_id, attempt_id;

-- Register future attempts in the same transaction as the metadata INSERT.
-- Keep historical mappings even after normal cleanup marks an attempt deleted.
-- The function owner can insert mappings even when Maple has a separate role.
CREATE FUNCTION gtfs.register_source_id() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    INSERT INTO gtfs.source_registry (onestop_feed_id, attempt_id)
    VALUES (NEW.onestop_feed_id, NEW.attempt_id)
    ON CONFLICT (onestop_feed_id, attempt_id) DO NOTHING;
    RETURN NEW;
END
$$;
CREATE TRIGGER register_source_id
AFTER INSERT OR UPDATE OF onestop_feed_id, attempt_id ON gtfs.ingested_static
FOR EACH ROW EXECUTE FUNCTION gtfs.register_source_id();

-- Stable, read-only numeric interfaces. Initially backed by existing tables
-- and Maple v2 compatibility readers. Later physical migrations replace
-- these definitions, keeping the same columns and source_id semantics.
CREATE VIEW gtfs.source_stops AS
SELECT s.source_id, t.*
FROM gtfs.stops t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_routes AS
SELECT s.source_id, t.*
FROM gtfs.routes t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_calendar AS
SELECT s.source_id, t.*
FROM gtfs.calendar t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_calendar_dates AS
SELECT s.source_id, t.*
FROM gtfs.calendar_dates t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_transfers AS
SELECT s.source_id, t.*
FROM gtfs.transfers t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_itinerary_pattern_meta AS
SELECT s.source_id, t.*
FROM gtfs.itinerary_pattern_meta t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_direction_pattern_meta AS
SELECT s.source_id, t.*
FROM gtfs.direction_pattern_meta t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_itinerary_pattern AS
SELECT s.source_id, t.*
FROM gtfs.itinerary_pattern t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_direction_pattern AS
SELECT s.source_id, t.*
FROM gtfs.direction_pattern t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_trips_compressed AS
SELECT s.source_id, t.*
FROM gtfs.trips_compressed t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_maple_v2_structure AS
SELECT s.source_id, t.*
FROM gtfs.maple_v2_structure t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_maple_v2_trip_major AS
SELECT s.source_id, t.*
FROM gtfs.maple_v2_trip_major t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_maple_v2_stop_unified AS
SELECT s.source_id, t.*
FROM gtfs.maple_v2_stop_unified t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_maple_v2_stop_metadata_reader AS
SELECT s.source_id, t.*
FROM gtfs.maple_v2_stop_metadata_reader t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_maple_v2_stop_columns_reader AS
SELECT s.source_id, t.*
FROM gtfs.maple_v2_stop_columns_reader t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_itinerary_pattern_gentian AS
SELECT s.source_id, t.*
FROM gtfs.itinerary_pattern_gentian t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);
