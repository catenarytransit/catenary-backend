\set ON_ERROR_STOP on
CREATE TEMP TABLE actual_numeric_trips AS
SELECT s.onestop_feed_id,t.trip_id,s.attempt_id,t.service_id,t.trip_short_name,
       t.direction_id,t.block_id,t.wheelchair_accessible,t.bikes_allowed,t.chateau,
       t.frequencies,t.has_frequencies,t.itinerary_pattern_id,t.route_id,t.start_time
FROM gtfs.trips_compressed t JOIN gtfs.source_registry s USING(source_id);
DO $reader_parity$
BEGIN
    IF EXISTS ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual_numeric_trips)
        UNION ALL (SELECT * FROM actual_numeric_trips EXCEPT ALL SELECT * FROM expected)) THEN
        RAISE EXCEPTION 'Stage 2 reader payload or source identity differs';
    END IF;
    IF (SELECT count(*) FROM gtfs.trips_compressed
        WHERE source_id=(SELECT source_id FROM gtfs.source_registry
                         WHERE onestop_feed_id='a' AND attempt_id='old'))<>1 THEN
        RAISE EXCEPTION 'Numeric per-source scan mixed equal trip IDs from different attempts';
    END IF;
    IF (SELECT service_id FROM gtfs.trips_compressed
        WHERE source_id=(SELECT source_id FROM gtfs.source_registry
                         WHERE onestop_feed_id='a' AND attempt_id='old') AND trip_id='same')<>'old-service' THEN
        RAISE EXCEPTION 'Numeric per-source scan selected the wrong attempt';
    END IF;
END $reader_parity$;
DROP TABLE actual_numeric_trips;
