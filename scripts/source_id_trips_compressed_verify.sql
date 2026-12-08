\set ON_ERROR_STOP on
-- Autocommit required by CREATE INDEX CONCURRENTLY.
SET lock_timeout='5s';
SET statement_timeout=0;
SELECT pg_advisory_lock(hashtext('gtfs.trips_compressed source migration'));
BEGIN;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.trips_compressed'::regclass AND attname='onestop_feed_id' AND NOT attisdropped) THEN
        RAISE EXCEPTION 'Trips already cut over';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.source_registry'::regclass AND conname='source_registry_trip_mapping_key') THEN
        ALTER TABLE gtfs.source_registry ADD CONSTRAINT source_registry_trip_mapping_key UNIQUE(source_id,onestop_feed_id,attempt_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass AND conname='trips_compressed_source_id_present') THEN
        ALTER TABLE gtfs.trips_compressed ADD CONSTRAINT trips_compressed_source_id_present CHECK (source_id IS NOT NULL) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass AND conname='trips_compressed_exact_source_fk') THEN
        ALTER TABLE gtfs.trips_compressed ADD CONSTRAINT trips_compressed_exact_source_fk
          FOREIGN KEY(source_id,onestop_feed_id,attempt_id)
          REFERENCES gtfs.source_registry(source_id,onestop_feed_id,attempt_id) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass AND conname='trips_compressed_source_id_fk') THEN
        ALTER TABLE gtfs.trips_compressed ADD CONSTRAINT trips_compressed_source_id_fk
          FOREIGN KEY(source_id) REFERENCES gtfs.source_registry(source_id) ON DELETE RESTRICT NOT VALID;
    END IF;
END $$;
COMMIT;
ALTER TABLE gtfs.trips_compressed VALIDATE CONSTRAINT trips_compressed_source_id_present;
ALTER TABLE gtfs.trips_compressed VALIDATE CONSTRAINT trips_compressed_exact_source_fk;
ALTER TABLE gtfs.trips_compressed VALIDATE CONSTRAINT trips_compressed_source_id_fk;
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS trips_compressed_source_trip_uidx
    ON gtfs.trips_compressed(source_id,trip_id);
-- Support Gentian's per-source itinerary-ordered scans without the view.
CREATE INDEX CONCURRENTLY IF NOT EXISTS trips_compressed_source_itin_trip_idx
    ON gtfs.trips_compressed(source_id,itinerary_pattern_id,trip_id);
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('gtfs.trips_compressed_source_trip_uidx')
        AND indrelid='gtfs.trips_compressed'::regclass AND indisvalid AND indisready AND indisunique
        AND indpred IS NULL AND indexprs IS NULL AND indnatts=2
        AND pg_get_indexdef(indexrelid,1,true)='source_id' AND pg_get_indexdef(indexrelid,2,true)='trip_id') THEN
        RAISE EXCEPTION 'Candidate unique index missing/invalid; inspect and drop only the invalid candidate before retry';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('gtfs.trips_compressed_source_itin_trip_idx')
        AND indrelid='gtfs.trips_compressed'::regclass AND indisvalid AND indisready) THEN
        RAISE EXCEPTION 'Candidate source/itinerary index missing/invalid';
    END IF;
END $$;
ANALYZE gtfs.trips_compressed;
SELECT pg_size_pretty(pg_relation_size('gtfs.trips_compressed')) AS heap,
       pg_size_pretty(pg_relation_size('gtfs.trips_compressed_pkey')) AS old_pk,
       pg_size_pretty(pg_relation_size('gtfs.trips_compressed_source_trip_uidx')) AS new_pk;
SELECT pg_advisory_unlock(hashtext('gtfs.trips_compressed source migration'));
