-- Only before physical cutover and with older readers deployed.
SET LOCAL lock_timeout='3s';
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.trips_compressed'::regclass
        AND attname='onestop_feed_id' AND NOT attisdropped) THEN
        RAISE EXCEPTION 'Physical trips cutover cannot be undone by Diesel down';
    END IF;
END $$;
DROP VIEW gtfs.legacy_trips_compressed RESTRICT;
DROP TRIGGER trips_compressed_fill_source_id ON gtfs.trips_compressed;
DROP FUNCTION gtfs.trips_compressed_fill_source_id();
ALTER TABLE gtfs.trips_compressed DROP COLUMN source_id RESTRICT;
ALTER TABLE gtfs.source_registry DROP CONSTRAINT IF EXISTS source_registry_trip_mapping_key RESTRICT;
