\set ON_ERROR_STOP on
-- Reader readiness is read-only apart from optional statistics maintenance.
-- Install numeric indexes through the Diesel migrations first.
SET statement_timeout=0;
SET lock_timeout='2s';
\ir source_id_trips_compressed_check_indexes.sql
\ir source_id_trips_compressed_check_mappings.sql
ANALYZE gtfs.trips_compressed;
SELECT pg_size_pretty(pg_relation_size('gtfs.trips_compressed')) AS heap,
       pg_size_pretty(pg_indexes_size('gtfs.trips_compressed')) AS indexes;
\echo 'Trips numeric index and source mapping verification passed'
