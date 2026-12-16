\set ON_ERROR_STOP on
-- Run as each actual application reader role. Mapping validation scans data;
-- no foreign keys or new registry indexes are required for reader readiness.
SET statement_timeout=0;
SET lock_timeout='2s';
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
DO $reader_preflight$
DECLARE trips regclass := to_regclass('gtfs.trips_compressed');
BEGIN
    IF trips IS NULL OR to_regclass('gtfs.source_registry') IS NULL THEN
        RAISE EXCEPTION 'Missing trips table or source registry';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=trips
        AND attname='source_id' AND atttypid='integer'::regtype AND NOT attisdropped) THEN
        RAISE EXCEPTION 'Stage 1 additive migration is not installed';
    END IF;
    IF NOT has_table_privilege(current_user,trips,'SELECT') OR
       NOT has_table_privilege(current_user,'gtfs.source_registry','SELECT') THEN
        RAISE EXCEPTION 'Reader role needs SELECT on trips_compressed and source_registry';
    END IF;
END $reader_preflight$;
\ir source_id_trips_compressed_check_indexes.sql
\ir source_id_trips_compressed_check_mappings.sql
COMMIT;
\echo 'Trips numeric reader preflight passed'
