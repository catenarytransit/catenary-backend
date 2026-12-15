\set ON_ERROR_STOP on
-- Catalog-only readiness check, run as each actual reader role before deployment.
DO $reader_preflight$
DECLARE
    trips regclass := to_regclass('gtfs.trips_compressed');
    expanded boolean;
    source_not_null boolean;
BEGIN
    IF trips IS NULL OR to_regclass('gtfs.source_registry') IS NULL THEN
        RAISE EXCEPTION 'Missing trips table or source registry';
    END IF;
    SELECT attnotnull INTO source_not_null FROM pg_attribute
    WHERE attrelid=trips AND attname='source_id' AND atttypid='integer'::regtype
      AND NOT attisdropped;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Stage 1 additive migration is not installed';
    END IF;
    expanded := EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=trips
                         AND attname='onestop_feed_id' AND NOT attisdropped);
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid=trips
        AND conname='trips_compressed_source_id_fk' AND contype='f' AND convalidated) THEN
        RAISE EXCEPTION 'Stage 1 source registry FK is not validated';
    END IF;
    IF expanded THEN
        IF (SELECT count(*) FROM pg_constraint WHERE conrelid=trips AND convalidated
          AND conname IN ('trips_compressed_source_id_present','trips_compressed_exact_source_fk'))<>2 THEN
            RAISE EXCEPTION 'Run Stage 1 backfill and verification before deploying numeric readers';
        END IF;
    ELSIF NOT source_not_null THEN
        RAISE EXCEPTION 'Numeric source_id must be NOT NULL after cutover';
    END IF;
    IF NOT has_table_privilege(current_user, trips, 'SELECT') OR
       NOT has_table_privilege(current_user, 'gtfs.source_registry', 'SELECT') THEN
        RAISE EXCEPTION 'Reader role needs SELECT on trips_compressed and source_registry';
    END IF;
END $reader_preflight$;
\echo 'Trips numeric reader preflight passed'
