\set ON_ERROR_STOP on
-- Run as migration owner before deploying numeric Maple writers. Each statement
-- is its own bounded transaction. Register missing identities, never promote
-- historical attempts, never mutate/delete timetable rows.
SET lock_timeout='3s';
SET statement_timeout='30min';
SET work_mem='8MB';

SELECT format('SELECT %L AS relation, gtfs.source_reconcile_legacy_table(%L) AS registered;',name,name)
FROM unnest(ARRAY['trips_compressed','trip_frequencies','itinerary_pattern','itinerary_pattern_meta','direction_pattern','direction_pattern_meta','calendar_dates','calendar','stopsforroute','transfers','rail_map_corridors','shapes','stops','routes','agencies','feed_info','maple_v2_structure','maple_v2_trip_major','maple_v2_stop_unified']) AS name
\gexec
