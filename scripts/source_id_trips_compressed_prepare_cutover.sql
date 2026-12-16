\set ON_ERROR_STOP on
-- Permanent integrity only; no composite registry index or exact mapping FK.
-- Run with ingestion paused if needed. Each successful phase is resumable.
SET lock_timeout='1s';
SET statement_timeout=0;
SELECT pg_advisory_lock(hashtext('gtfs.trips_compressed source migration'));
\ir source_id_trips_compressed_check_indexes.sql
-- Installing an FK uses locks compatible with ordinary SELECT.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass
        AND conname='trips_compressed_source_id_fk') THEN
        ALTER TABLE gtfs.trips_compressed ADD CONSTRAINT trips_compressed_source_id_fk
            FOREIGN KEY(source_id) REFERENCES gtfs.source_registry(source_id) ON DELETE RESTRICT NOT VALID;
    END IF;
END $$;
ALTER TABLE gtfs.trips_compressed VALIDATE CONSTRAINT trips_compressed_source_id_fk;
-- The only exclusive lock here is for installing a metadata-only CHECK.
-- Never queue an exclusive request behind long-lived production readers.
BEGIN;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass
        AND conname='trips_compressed_source_id_present') THEN
        IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.trips_compressed'::regclass
            AND attname='onestop_feed_id' AND NOT attisdropped) THEN
            RAISE EXCEPTION 'Trips already cut over';
        END IF;
        LOCK TABLE gtfs.trips_compressed IN ACCESS EXCLUSIVE MODE NOWAIT;
        ALTER TABLE gtfs.trips_compressed ADD CONSTRAINT trips_compressed_source_id_present
            CHECK (source_id IS NOT NULL) NOT VALID;
    END IF;
END $$;
COMMIT;
ALTER TABLE gtfs.trips_compressed VALIDATE CONSTRAINT trips_compressed_source_id_present;
SELECT pg_advisory_unlock(hashtext('gtfs.trips_compressed source migration'));
