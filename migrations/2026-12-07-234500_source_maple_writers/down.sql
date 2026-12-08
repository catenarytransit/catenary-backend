-- Roll back Maple binaries first. Retain the source registry and all rows.
SET LOCAL lock_timeout='3s';
DROP FUNCTION gtfs.source_publish_maple_v2(integer);
DROP FUNCTION gtfs.source_reconcile_legacy_table(text);
DROP FUNCTION gtfs.source_update_stop_matches(integer,text[],bigint[],bigint[]);
DROP FUNCTION gtfs.source_set_route_slugs(integer[],text[],text[]);
DROP FUNCTION gtfs.source_set_agency_spatial(integer,text,text[],text[],geometry);
DROP FUNCTION gtfs.source_set_agency_unified(integer,text,text);
DROP FUNCTION gtfs.source_refresh_shape_coverage(integer);
DROP FUNCTION gtfs.source_hide_corridor_routes(integer,text[]);
DROP FUNCTION gtfs.source_set_spatial(text,integer,boolean);
DROP FUNCTION gtfs.source_set_chateau(text,integer[],text);
DROP FUNCTION gtfs.source_delete_rows(text,integer[]);
DROP VIEW gtfs.write_source_maple_v2_stop_unified RESTRICT;
DROP VIEW gtfs.write_source_maple_v2_trip_major RESTRICT;
DROP VIEW gtfs.write_source_maple_v2_structure RESTRICT;
DROP VIEW gtfs.write_source_transfers RESTRICT;
DROP VIEW gtfs.write_source_feed_info RESTRICT;
DROP VIEW gtfs.write_source_rail_map_corridors RESTRICT;
DROP VIEW gtfs.write_source_shapes_ignore_duplicates RESTRICT;
DROP VIEW gtfs.write_source_shapes RESTRICT;
DROP VIEW gtfs.write_source_stops RESTRICT;
DROP VIEW gtfs.write_source_routes RESTRICT;
DROP VIEW gtfs.write_source_trips_compressed RESTRICT;
DROP VIEW gtfs.write_source_itinerary_pattern_meta RESTRICT;
DROP VIEW gtfs.write_source_itinerary_pattern RESTRICT;
DROP VIEW gtfs.write_source_direction_pattern_meta RESTRICT;
DROP VIEW gtfs.write_source_direction_pattern RESTRICT;
DROP VIEW gtfs.write_source_calendar_dates RESTRICT;
DROP VIEW gtfs.write_source_calendar RESTRICT;
DROP VIEW gtfs.write_source_agencies RESTRICT;
CREATE OR REPLACE FUNCTION gtfs.register_source_id() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    INSERT INTO gtfs.source_registry (onestop_feed_id,attempt_id)
    VALUES (NEW.onestop_feed_id,NEW.attempt_id)
    ON CONFLICT (onestop_feed_id,attempt_id) DO NOTHING;
    RETURN NEW;
END $$;
DROP FUNCTION gtfs.ensure_source_id(text,text);
