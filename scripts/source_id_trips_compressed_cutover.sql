\set ON_ERROR_STOP on
\if :{?confirm}
\else
  \echo 'Specify -v confirm=DROP_LEGACY_TRIP_IDS after validation, backup and upgrading all readers/writers'
  \quit 3
\endif
SET lock_timeout='1s';
SET statement_timeout=0;
SELECT pg_advisory_lock(hashtext('gtfs.trips_compressed source migration'));
BEGIN;
SELECT set_config('gtfs.trip_cutover_confirm',:'confirm',true);
-- Stabilize mappings while allowing ordinary reads. Pause all timetable/registry
-- writers first. No heap scan under ACCESS EXCLUSIVE.
LOCK TABLE gtfs.trips_compressed IN SHARE ROW EXCLUSIVE MODE NOWAIT;
LOCK TABLE gtfs.source_registry IN SHARE MODE NOWAIT;
DO $$
BEGIN
    IF current_setting('gtfs.trip_cutover_confirm')<>'DROP_LEGACY_TRIP_IDS' THEN
        RAISE EXCEPTION 'Explicit cutover confirmation required';
    END IF;
    IF (SELECT count(*) FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass
        AND convalidated AND conname IN ('trips_compressed_source_id_present','trips_compressed_source_id_fk'))<>2 THEN
        RAISE EXCEPTION 'Run prepare_cutover to validate the non-null CHECK and permanent numeric FK';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.trips_compressed'::regclass AND contype='p'
        AND conname='trips_compressed_pkey' AND pg_get_constraintdef(oid)='PRIMARY KEY (onestop_feed_id, attempt_id, trip_id)') THEN
        RAISE EXCEPTION 'Unexpected existing primary key';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('gtfs.trips_compressed_source_trip_uidx')
        AND indrelid='gtfs.trips_compressed'::regclass AND indisvalid AND indisready AND indisunique
        AND indpred IS NULL AND indexprs IS NULL AND indnatts=2
        AND pg_get_indexdef(indexrelid,1,true)='source_id' AND pg_get_indexdef(indexrelid,2,true)='trip_id') THEN
        RAISE EXCEPTION 'Validated replacement index required';
    END IF;
END $$;

\ir source_id_trips_compressed_check_indexes.sql
\ir source_id_trips_compressed_check_mappings.sql
-- Only the short metadata switch requires an exclusive lock. No wait queue.
SET LOCAL statement_timeout='30s';
LOCK TABLE gtfs.trips_compressed IN ACCESS EXCLUSIVE MODE NOWAIT;

-- Preserve view column order, types, owners and grants. Only callers that
-- actually require text provenance need the registry join after cutover.

CREATE OR REPLACE VIEW gtfs.legacy_trips_compressed AS
SELECT s.onestop_feed_id, t.trip_id, s.attempt_id, t.service_id, t.trip_short_name, t.direction_id, t.block_id, t.wheelchair_accessible, t.bikes_allowed, t.chateau, t.frequencies, t.has_frequencies, t.itinerary_pattern_id, t.route_id, t.start_time
FROM gtfs.trips_compressed t JOIN gtfs.source_registry s ON s.source_id=t.source_id;
CREATE OR REPLACE VIEW gtfs.source_trips_compressed AS
SELECT t.source_id, s.onestop_feed_id, t.trip_id, s.attempt_id, t.service_id, t.trip_short_name, t.direction_id, t.block_id, t.wheelchair_accessible, t.bikes_allowed, t.chateau, t.frequencies, t.has_frequencies, t.itinerary_pattern_id, t.route_id, t.start_time
FROM gtfs.trips_compressed t JOIN gtfs.source_registry s ON s.source_id=t.source_id;
CREATE OR REPLACE VIEW gtfs.write_source_trips_compressed AS
SELECT t.source_id, t.trip_id, t.service_id, t.trip_short_name, t.direction_id, t.block_id, t.wheelchair_accessible, t.bikes_allowed, t.chateau, t.frequencies, t.has_frequencies, t.itinerary_pattern_id, t.route_id, t.start_time FROM gtfs.trips_compressed t;
CREATE OR REPLACE RULE write_source_trips_compressed_insert AS
ON INSERT TO gtfs.write_source_trips_compressed DO INSTEAD
INSERT INTO gtfs.trips_compressed(source_id, trip_id, service_id, trip_short_name, direction_id, block_id, wheelchair_accessible, bikes_allowed, chateau, frequencies, has_frequencies, itinerary_pattern_id, route_id, start_time)
VALUES(NEW.source_id, NEW.trip_id, NEW.service_id, NEW.trip_short_name, NEW.direction_id, NEW.block_id, NEW.wheelchair_accessible, NEW.bikes_allowed, NEW.chateau, NEW.frequencies, NEW.has_frequencies, NEW.itinerary_pattern_id, NEW.route_id, NEW.start_time);

-- Validated CHECK permits SET NOT NULL without a heap scan.
ALTER TABLE gtfs.trips_compressed ALTER COLUMN source_id SET NOT NULL;
ALTER TABLE gtfs.trips_compressed DROP CONSTRAINT trips_compressed_source_id_present;
ALTER TABLE gtfs.trips_compressed DROP CONSTRAINT IF EXISTS trips_compressed_exact_source_fk;
DROP TRIGGER trips_compressed_fill_source_id ON gtfs.trips_compressed;
DROP FUNCTION gtfs.trips_compressed_fill_source_id();
ALTER TABLE gtfs.trips_compressed DROP CONSTRAINT trips_compressed_pkey RESTRICT;
ALTER TABLE gtfs.trips_compressed ADD CONSTRAINT trips_compressed_pkey
    PRIMARY KEY USING INDEX trips_compressed_source_trip_uidx;
ALTER TABLE gtfs.trips_compressed DROP COLUMN onestop_feed_id RESTRICT,
    DROP COLUMN attempt_id RESTRICT;
-- An older rollout may have installed a redundant registry constraint.
-- Leave it alone here: dropping it could require an exclusive registry lock.
\ir source_id_physical_maintenance.sql
COMMIT;
SET statement_timeout=0;
ANALYZE gtfs.trips_compressed;
SELECT pg_advisory_unlock(hashtext('gtfs.trips_compressed source migration'));
