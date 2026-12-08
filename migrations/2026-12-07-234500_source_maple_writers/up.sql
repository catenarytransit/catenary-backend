-- Expand only: views, rules and functions; never rewrite existing schedule rows.
-- No automatic scan or backfill. Run the explicit registry reconciliation before
-- deploying numeric writers, then use the existing Maple per-feed advisory lock.
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '60s';

-- A source is reserved before the first GTFS row, not when the ingest succeeds.
-- Reservation never changes lifecycle metadata or publishes an attempt.
CREATE FUNCTION gtfs.ensure_source_id(p_feed text, p_attempt text) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE result integer;
BEGIN
    IF p_feed IS NULL OR p_attempt IS NULL OR p_feed='' OR p_attempt='' THEN
        RAISE EXCEPTION 'Empty source identity';
    END IF;
    SELECT source_id INTO result FROM gtfs.source_registry
    WHERE onestop_feed_id=p_feed AND attempt_id=p_attempt;
    IF FOUND THEN RETURN result; END IF;
    INSERT INTO gtfs.source_registry(onestop_feed_id,attempt_id)
    VALUES(p_feed,p_attempt) ON CONFLICT (onestop_feed_id,attempt_id) DO NOTHING
    RETURNING source_id INTO result;
    IF NOT FOUND THEN
        SELECT source_id INTO STRICT result FROM gtfs.source_registry
        WHERE onestop_feed_id=p_feed AND attempt_id=p_attempt;
    END IF;
    RETURN result;
END $$;
REVOKE ALL ON FUNCTION gtfs.ensure_source_id(text,text) FROM PUBLIC;
-- The existing SECURITY DEFINER metadata trigger shares the migration owner.
CREATE OR REPLACE FUNCTION gtfs.register_source_id() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM gtfs.ensure_source_id(NEW.onestop_feed_id,NEW.attempt_id);
    RETURN NEW;
END $$;

-- Copy column defaults only for the fields present in the view. Geometry
-- generated columns, transfer sequence IDs and v2 encoding_version remain
-- omitted, letting the real backing table supply them as before.
CREATE FUNCTION gtfs.copy_source_writer_defaults(p_table regclass,p_view regclass)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE d record;
BEGIN
    FOR d IN SELECT a.attname, pg_get_expr(ad.adbin,ad.adrelid) AS expr
        FROM pg_attribute a JOIN pg_attrdef ad ON ad.adrelid=a.attrelid AND ad.adnum=a.attnum
        JOIN pg_attribute v ON v.attrelid=p_view AND v.attname=a.attname AND NOT v.attisdropped
        WHERE a.attrelid=p_table AND NOT a.attisdropped AND a.attgenerated=''
    LOOP
        EXECUTE format('ALTER VIEW %s ALTER COLUMN %I SET DEFAULT %s', p_view, d.attname, d.expr);
    END LOOP;
END $$;

-- Single set-based INSERT per batch; no row triggers, second permanent copy,
-- JSON conversion of geometries, or client-visible change to schedule IDs.
-- Rules run against the existing typed table with its original constraints.
-- DO NOTHING is part of the backing rule only for the original duplicate-
-- tolerant shape and rail-corridor writers; strict shape insert stays strict.
CREATE VIEW gtfs.write_source_agencies AS
SELECT s.source_id, t.agency_id, t.agency_name, t.agency_name_translations, t.agency_url, t.agency_url_translations, t.agency_timezone, t.agency_lang, t.agency_phone, t.agency_fare_url, t.agency_fare_url_translations, t.chateau, t.unified_agency_id, t.level_0s, t.level_1s, t.has_rail, t.has_tram, t.has_metro, t.has_ferry, t.has_bus, t.bbox
FROM gtfs.agencies t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.static_onestop_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_agencies_insert AS ON INSERT TO gtfs.write_source_agencies
DO INSTEAD INSERT INTO gtfs.agencies (static_onestop_id, attempt_id, agency_id, agency_name, agency_name_translations, agency_url, agency_url_translations, agency_timezone, agency_lang, agency_phone, agency_fare_url, agency_fare_url_translations, chateau, unified_agency_id, level_0s, level_1s, has_rail, has_tram, has_metro, has_ferry, has_bus, bbox)
SELECT s.onestop_feed_id, s.attempt_id, NEW.agency_id, NEW.agency_name, NEW.agency_name_translations, NEW.agency_url, NEW.agency_url_translations, NEW.agency_timezone, NEW.agency_lang, NEW.agency_phone, NEW.agency_fare_url, NEW.agency_fare_url_translations, NEW.chateau, NEW.unified_agency_id, NEW.level_0s, NEW.level_1s, NEW.has_rail, NEW.has_tram, NEW.has_metro, NEW.has_ferry, NEW.has_bus, NEW.bbox
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.agencies'::regclass, 'gtfs.write_source_agencies'::regclass);

CREATE VIEW gtfs.write_source_calendar AS
SELECT s.source_id, t.service_id, t.monday, t.tuesday, t.wednesday, t.thursday, t.friday, t.saturday, t.sunday, t.gtfs_start_date, t.gtfs_end_date, t.chateau
FROM gtfs.calendar t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_calendar_insert AS ON INSERT TO gtfs.write_source_calendar
DO INSTEAD INSERT INTO gtfs.calendar (onestop_feed_id, attempt_id, service_id, monday, tuesday, wednesday, thursday, friday, saturday, sunday, gtfs_start_date, gtfs_end_date, chateau)
SELECT s.onestop_feed_id, s.attempt_id, NEW.service_id, NEW.monday, NEW.tuesday, NEW.wednesday, NEW.thursday, NEW.friday, NEW.saturday, NEW.sunday, NEW.gtfs_start_date, NEW.gtfs_end_date, NEW.chateau
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.calendar'::regclass, 'gtfs.write_source_calendar'::regclass);

CREATE VIEW gtfs.write_source_calendar_dates AS
SELECT s.source_id, t.service_id, t.gtfs_date, t.exception_type, t.chateau
FROM gtfs.calendar_dates t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_calendar_dates_insert AS ON INSERT TO gtfs.write_source_calendar_dates
DO INSTEAD INSERT INTO gtfs.calendar_dates (onestop_feed_id, attempt_id, service_id, gtfs_date, exception_type, chateau)
SELECT s.onestop_feed_id, s.attempt_id, NEW.service_id, NEW.gtfs_date, NEW.exception_type, NEW.chateau
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.calendar_dates'::regclass, 'gtfs.write_source_calendar_dates'::regclass);

CREATE VIEW gtfs.write_source_direction_pattern AS
SELECT s.source_id, t.chateau, t.direction_pattern_id, t.stop_id, t.stop_sequence, t.arrival_time_since_start, t.departure_time_since_start, t.interpolated_time_since_start, t.stop_headsign_idx
FROM gtfs.direction_pattern t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_direction_pattern_insert AS ON INSERT TO gtfs.write_source_direction_pattern
DO INSTEAD INSERT INTO gtfs.direction_pattern (onestop_feed_id, attempt_id, chateau, direction_pattern_id, stop_id, stop_sequence, arrival_time_since_start, departure_time_since_start, interpolated_time_since_start, stop_headsign_idx)
SELECT s.onestop_feed_id, s.attempt_id, NEW.chateau, NEW.direction_pattern_id, NEW.stop_id, NEW.stop_sequence, NEW.arrival_time_since_start, NEW.departure_time_since_start, NEW.interpolated_time_since_start, NEW.stop_headsign_idx
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.direction_pattern'::regclass, 'gtfs.write_source_direction_pattern'::regclass);

CREATE VIEW gtfs.write_source_direction_pattern_meta AS
SELECT s.source_id, t.chateau, t.direction_pattern_id, t.headsign_or_destination, t.gtfs_shape_id, t.fake_shape, t.route_id, t.route_type, t.direction_id, t.stop_headsigns_unique_list, t.direction_pattern_id_parents, t.row_count
FROM gtfs.direction_pattern_meta t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_direction_pattern_meta_insert AS ON INSERT TO gtfs.write_source_direction_pattern_meta
DO INSTEAD INSERT INTO gtfs.direction_pattern_meta (onestop_feed_id, attempt_id, chateau, direction_pattern_id, headsign_or_destination, gtfs_shape_id, fake_shape, route_id, route_type, direction_id, stop_headsigns_unique_list, direction_pattern_id_parents, row_count)
SELECT s.onestop_feed_id, s.attempt_id, NEW.chateau, NEW.direction_pattern_id, NEW.headsign_or_destination, NEW.gtfs_shape_id, NEW.fake_shape, NEW.route_id, NEW.route_type, NEW.direction_id, NEW.stop_headsigns_unique_list, NEW.direction_pattern_id_parents, NEW.row_count
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.direction_pattern_meta'::regclass, 'gtfs.write_source_direction_pattern_meta'::regclass);

CREATE VIEW gtfs.write_source_itinerary_pattern AS
SELECT s.source_id, t.itinerary_pattern_id, t.stop_sequence, t.arrival_time_since_start, t.departure_time_since_start, t.interpolated_time_since_start, t.stop_id, t.chateau, t.gtfs_stop_sequence, t.timepoint, t.stop_headsign_idx, t.pickup_type, t.drop_off_type
FROM gtfs.itinerary_pattern t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_itinerary_pattern_insert AS ON INSERT TO gtfs.write_source_itinerary_pattern
DO INSTEAD INSERT INTO gtfs.itinerary_pattern (onestop_feed_id, attempt_id, itinerary_pattern_id, stop_sequence, arrival_time_since_start, departure_time_since_start, interpolated_time_since_start, stop_id, chateau, gtfs_stop_sequence, timepoint, stop_headsign_idx, pickup_type, drop_off_type)
SELECT s.onestop_feed_id, s.attempt_id, NEW.itinerary_pattern_id, NEW.stop_sequence, NEW.arrival_time_since_start, NEW.departure_time_since_start, NEW.interpolated_time_since_start, NEW.stop_id, NEW.chateau, NEW.gtfs_stop_sequence, NEW.timepoint, NEW.stop_headsign_idx, NEW.pickup_type, NEW.drop_off_type
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.itinerary_pattern'::regclass, 'gtfs.write_source_itinerary_pattern'::regclass);

CREATE VIEW gtfs.write_source_itinerary_pattern_meta AS
SELECT s.source_id, t.trip_ids, t.itinerary_pattern_id, t.chateau, t.trip_headsign, t.trip_headsign_translations, t.shape_id, t.timezone, t.route_id, t.direction_pattern_id, t.row_count
FROM gtfs.itinerary_pattern_meta t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_itinerary_pattern_meta_insert AS ON INSERT TO gtfs.write_source_itinerary_pattern_meta
DO INSTEAD INSERT INTO gtfs.itinerary_pattern_meta (onestop_feed_id, attempt_id, trip_ids, itinerary_pattern_id, chateau, trip_headsign, trip_headsign_translations, shape_id, timezone, route_id, direction_pattern_id, row_count)
SELECT s.onestop_feed_id, s.attempt_id, NEW.trip_ids, NEW.itinerary_pattern_id, NEW.chateau, NEW.trip_headsign, NEW.trip_headsign_translations, NEW.shape_id, NEW.timezone, NEW.route_id, NEW.direction_pattern_id, NEW.row_count
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.itinerary_pattern_meta'::regclass, 'gtfs.write_source_itinerary_pattern_meta'::regclass);

CREATE VIEW gtfs.write_source_trips_compressed AS
SELECT s.source_id, t.trip_id, t.service_id, t.trip_short_name, t.direction_id, t.block_id, t.wheelchair_accessible, t.bikes_allowed, t.chateau, t.frequencies, t.has_frequencies, t.itinerary_pattern_id, t.route_id, t.start_time
FROM gtfs.trips_compressed t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_trips_compressed_insert AS ON INSERT TO gtfs.write_source_trips_compressed
DO INSTEAD INSERT INTO gtfs.trips_compressed (onestop_feed_id, attempt_id, trip_id, service_id, trip_short_name, direction_id, block_id, wheelchair_accessible, bikes_allowed, chateau, frequencies, has_frequencies, itinerary_pattern_id, route_id, start_time)
SELECT s.onestop_feed_id, s.attempt_id, NEW.trip_id, NEW.service_id, NEW.trip_short_name, NEW.direction_id, NEW.block_id, NEW.wheelchair_accessible, NEW.bikes_allowed, NEW.chateau, NEW.frequencies, NEW.has_frequencies, NEW.itinerary_pattern_id, NEW.route_id, NEW.start_time
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.trips_compressed'::regclass, 'gtfs.write_source_trips_compressed'::regclass);

CREATE VIEW gtfs.write_source_routes AS
SELECT s.source_id, t.route_id, t.url_slug_for_unified_agency, t.short_name, t.short_name_translations, t.long_name, t.long_name_translations, t.gtfs_desc, t.gtfs_desc_translations, t.route_type, t.url, t.url_translations, t.agency_id, t.gtfs_order, t.color, t.text_color, t.continuous_pickup, t.continuous_drop_off, t.shapes_list, t.chateau
FROM gtfs.routes t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_routes_insert AS ON INSERT TO gtfs.write_source_routes
DO INSTEAD INSERT INTO gtfs.routes (onestop_feed_id, attempt_id, route_id, url_slug_for_unified_agency, short_name, short_name_translations, long_name, long_name_translations, gtfs_desc, gtfs_desc_translations, route_type, url, url_translations, agency_id, gtfs_order, color, text_color, continuous_pickup, continuous_drop_off, shapes_list, chateau)
SELECT s.onestop_feed_id, s.attempt_id, NEW.route_id, NEW.url_slug_for_unified_agency, NEW.short_name, NEW.short_name_translations, NEW.long_name, NEW.long_name_translations, NEW.gtfs_desc, NEW.gtfs_desc_translations, NEW.route_type, NEW.url, NEW.url_translations, NEW.agency_id, NEW.gtfs_order, NEW.color, NEW.text_color, NEW.continuous_pickup, NEW.continuous_drop_off, NEW.shapes_list, NEW.chateau
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.routes'::regclass, 'gtfs.write_source_routes'::regclass);

CREATE VIEW gtfs.write_source_stops AS
SELECT s.source_id, t.gtfs_id, t.name, t.name_translations, t.displayname, t.code, t.gtfs_desc, t.gtfs_desc_translations, t.location_type, t.parent_station, t.zone_id, t.url, t.point, t.timezone, t.wheelchair_boarding, t.primary_route_type, t.level_id, t.platform_code, t.platform_code_translations, t.routes, t.route_types, t.children_ids, t.children_route_types, t.station_feature, t.hidden, t.chateau, t.location_alias, t.tts_name_translations, t.tts_name, t.allowed_spatial_query, t.osm_station_id, t.osm_platform_id
FROM gtfs.stops t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_stops_insert AS ON INSERT TO gtfs.write_source_stops
DO INSTEAD INSERT INTO gtfs.stops (onestop_feed_id, attempt_id, gtfs_id, name, name_translations, displayname, code, gtfs_desc, gtfs_desc_translations, location_type, parent_station, zone_id, url, point, timezone, wheelchair_boarding, primary_route_type, level_id, platform_code, platform_code_translations, routes, route_types, children_ids, children_route_types, station_feature, hidden, chateau, location_alias, tts_name_translations, tts_name, allowed_spatial_query, osm_station_id, osm_platform_id)
SELECT s.onestop_feed_id, s.attempt_id, NEW.gtfs_id, NEW.name, NEW.name_translations, NEW.displayname, NEW.code, NEW.gtfs_desc, NEW.gtfs_desc_translations, NEW.location_type, NEW.parent_station, NEW.zone_id, NEW.url, NEW.point, NEW.timezone, NEW.wheelchair_boarding, NEW.primary_route_type, NEW.level_id, NEW.platform_code, NEW.platform_code_translations, NEW.routes, NEW.route_types, NEW.children_ids, NEW.children_route_types, NEW.station_feature, NEW.hidden, NEW.chateau, NEW.location_alias, NEW.tts_name_translations, NEW.tts_name, NEW.allowed_spatial_query, NEW.osm_station_id, NEW.osm_platform_id
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.stops'::regclass, 'gtfs.write_source_stops'::regclass);

CREATE VIEW gtfs.write_source_shapes AS
SELECT s.source_id, t.shape_id, t.linestring, t.color, t.routes, t.route_type, t.route_label, t.route_label_translations, t.text_color, t.chateau, t.allowed_spatial_query, t.stop_to_stop_generated, t.rail_segmented
FROM gtfs.shapes t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_shapes_insert AS ON INSERT TO gtfs.write_source_shapes
DO INSTEAD INSERT INTO gtfs.shapes (onestop_feed_id, attempt_id, shape_id, linestring, color, routes, route_type, route_label, route_label_translations, text_color, chateau, allowed_spatial_query, stop_to_stop_generated, rail_segmented)
SELECT s.onestop_feed_id, s.attempt_id, NEW.shape_id, NEW.linestring, NEW.color, NEW.routes, NEW.route_type, NEW.route_label, NEW.route_label_translations, NEW.text_color, NEW.chateau, NEW.allowed_spatial_query, NEW.stop_to_stop_generated, NEW.rail_segmented
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.shapes'::regclass, 'gtfs.write_source_shapes'::regclass);

CREATE VIEW gtfs.write_source_shapes_ignore_duplicates AS
SELECT s.source_id, t.shape_id, t.linestring, t.color, t.routes, t.route_type, t.route_label, t.route_label_translations, t.text_color, t.chateau, t.allowed_spatial_query, t.stop_to_stop_generated, t.rail_segmented
FROM gtfs.shapes t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_shapes_ignore_duplicates_insert AS ON INSERT TO gtfs.write_source_shapes_ignore_duplicates
DO INSTEAD INSERT INTO gtfs.shapes (onestop_feed_id, attempt_id, shape_id, linestring, color, routes, route_type, route_label, route_label_translations, text_color, chateau, allowed_spatial_query, stop_to_stop_generated, rail_segmented)
SELECT s.onestop_feed_id, s.attempt_id, NEW.shape_id, NEW.linestring, NEW.color, NEW.routes, NEW.route_type, NEW.route_label, NEW.route_label_translations, NEW.text_color, NEW.chateau, NEW.allowed_spatial_query, NEW.stop_to_stop_generated, NEW.rail_segmented
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id
ON CONFLICT DO NOTHING;

SELECT gtfs.copy_source_writer_defaults('gtfs.shapes'::regclass, 'gtfs.write_source_shapes_ignore_duplicates'::regclass);

CREATE VIEW gtfs.write_source_rail_map_corridors AS
SELECT s.source_id, t.chateau, t.scope, t.group_id, t.segment_id, t.route_id, t.agency_id, t.route_type, t.routes, t.route_members, t.source_shape_ids, t.route_label, t.color, t.text_color, t.from_station_id, t.to_station_id, t.from_node_id, t.to_node_id, t.source_shape_id, t.length_m, t.linestring, t.stop_to_stop_generated, t.allowed_spatial_query, t.use_for_map
FROM gtfs.rail_map_corridors t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_rail_map_corridors_insert AS ON INSERT TO gtfs.write_source_rail_map_corridors
DO INSTEAD INSERT INTO gtfs.rail_map_corridors (onestop_feed_id, attempt_id, chateau, scope, group_id, segment_id, route_id, agency_id, route_type, routes, route_members, source_shape_ids, route_label, color, text_color, from_station_id, to_station_id, from_node_id, to_node_id, source_shape_id, length_m, linestring, stop_to_stop_generated, allowed_spatial_query, use_for_map)
SELECT s.onestop_feed_id, s.attempt_id, NEW.chateau, NEW.scope, NEW.group_id, NEW.segment_id, NEW.route_id, NEW.agency_id, NEW.route_type, NEW.routes, NEW.route_members, NEW.source_shape_ids, NEW.route_label, NEW.color, NEW.text_color, NEW.from_station_id, NEW.to_station_id, NEW.from_node_id, NEW.to_node_id, NEW.source_shape_id, NEW.length_m, NEW.linestring, NEW.stop_to_stop_generated, NEW.allowed_spatial_query, NEW.use_for_map
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id
ON CONFLICT DO NOTHING;

SELECT gtfs.copy_source_writer_defaults('gtfs.rail_map_corridors'::regclass, 'gtfs.write_source_rail_map_corridors'::regclass);

CREATE VIEW gtfs.write_source_feed_info AS
SELECT s.source_id, t.feed_publisher_name, t.feed_publisher_url, t.feed_lang, t.feed_start_date, t.feed_end_date, t.feed_version, t.chateau, t.default_lang, t.feed_contact_email, t.feed_contact_url
FROM gtfs.feed_info t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_feed_info_insert AS ON INSERT TO gtfs.write_source_feed_info
DO INSTEAD INSERT INTO gtfs.feed_info (onestop_feed_id, attempt_id, feed_publisher_name, feed_publisher_url, feed_lang, feed_start_date, feed_end_date, feed_version, chateau, default_lang, feed_contact_email, feed_contact_url)
SELECT s.onestop_feed_id, s.attempt_id, NEW.feed_publisher_name, NEW.feed_publisher_url, NEW.feed_lang, NEW.feed_start_date, NEW.feed_end_date, NEW.feed_version, NEW.chateau, NEW.default_lang, NEW.feed_contact_email, NEW.feed_contact_url
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.feed_info'::regclass, 'gtfs.write_source_feed_info'::regclass);

CREATE VIEW gtfs.write_source_transfers AS
SELECT s.source_id, t.from_stop_id, t.to_stop_id, t.transfer_type, t.min_transfer_seconds, t.from_route_id, t.to_route_id, t.from_trip_id, t.to_trip_id
FROM gtfs.transfers t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_transfers_insert AS ON INSERT TO gtfs.write_source_transfers
DO INSTEAD INSERT INTO gtfs.transfers (onestop_feed_id, attempt_id, from_stop_id, to_stop_id, transfer_type, min_transfer_seconds, from_route_id, to_route_id, from_trip_id, to_trip_id)
SELECT s.onestop_feed_id, s.attempt_id, NEW.from_stop_id, NEW.to_stop_id, NEW.transfer_type, NEW.min_transfer_seconds, NEW.from_route_id, NEW.to_route_id, NEW.from_trip_id, NEW.to_trip_id
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.transfers'::regclass, 'gtfs.write_source_transfers'::regclass);

CREATE VIEW gtfs.write_source_maple_v2_structure AS
SELECT s.source_id, t.structure_id, t.stop_count, t.timing_count
FROM gtfs.maple_v2_structure t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_maple_v2_structure_insert AS ON INSERT TO gtfs.write_source_maple_v2_structure
DO INSTEAD INSERT INTO gtfs.maple_v2_structure (onestop_feed_id, attempt_id, structure_id, stop_count, timing_count)
SELECT s.onestop_feed_id, s.attempt_id, NEW.structure_id, NEW.stop_count, NEW.timing_count
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.maple_v2_structure'::regclass, 'gtfs.write_source_maple_v2_structure'::regclass);

CREATE VIEW gtfs.write_source_maple_v2_trip_major AS
SELECT s.source_id, t.structure_id, t.timing_index, t.itinerary_pattern_id, t.byte_width, t.payload, t.exception_indices, t.exception_arrivals, t.exception_departures, t.exception_interpolated
FROM gtfs.maple_v2_trip_major t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_maple_v2_trip_major_insert AS ON INSERT TO gtfs.write_source_maple_v2_trip_major
DO INSTEAD INSERT INTO gtfs.maple_v2_trip_major (onestop_feed_id, attempt_id, structure_id, timing_index, itinerary_pattern_id, byte_width, payload, exception_indices, exception_arrivals, exception_departures, exception_interpolated)
SELECT s.onestop_feed_id, s.attempt_id, NEW.structure_id, NEW.timing_index, NEW.itinerary_pattern_id, NEW.byte_width, NEW.payload, NEW.exception_indices, NEW.exception_arrivals, NEW.exception_departures, NEW.exception_interpolated
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.maple_v2_trip_major'::regclass, 'gtfs.write_source_maple_v2_trip_major'::regclass);

CREATE VIEW gtfs.write_source_maple_v2_stop_unified AS
SELECT s.source_id, t.structure_id, t.stop_index, t.base, t.unit, t.bit_width, t.payload, t.exception_indices, t.exception_arrivals, t.exception_departures, t.exception_interpolated, t.min_departure_offset, t.max_departure_offset, t.stop_id, t.gtfs_stop_sequence, t.metadata
FROM gtfs.maple_v2_stop_unified t JOIN gtfs.source_registry s ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE RULE write_source_maple_v2_stop_unified_insert AS ON INSERT TO gtfs.write_source_maple_v2_stop_unified
DO INSTEAD INSERT INTO gtfs.maple_v2_stop_unified (onestop_feed_id, attempt_id, structure_id, stop_index, base, unit, bit_width, payload, exception_indices, exception_arrivals, exception_departures, exception_interpolated, min_departure_offset, max_departure_offset, stop_id, gtfs_stop_sequence, metadata)
SELECT s.onestop_feed_id, s.attempt_id, NEW.structure_id, NEW.stop_index, NEW.base, NEW.unit, NEW.bit_width, NEW.payload, NEW.exception_indices, NEW.exception_arrivals, NEW.exception_departures, NEW.exception_interpolated, NEW.min_departure_offset, NEW.max_departure_offset, NEW.stop_id, NEW.gtfs_stop_sequence, NEW.metadata
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

SELECT gtfs.copy_source_writer_defaults('gtfs.maple_v2_stop_unified'::regclass, 'gtfs.write_source_maple_v2_stop_unified'::regclass);

DROP FUNCTION gtfs.copy_source_writer_defaults(regclass,regclass);

CREATE FUNCTION gtfs.source_delete_rows(p_table text,p_sources integer[])
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; feed_col text;
BEGIN
    IF p_table IS NULL OR NOT p_table=ANY(ARRAY['trips_compressed','trip_frequencies','itinerary_pattern','itinerary_pattern_meta','direction_pattern','direction_pattern_meta','calendar_dates','calendar','stopsforroute','transfers','rail_map_corridors','shapes','stops','routes','agencies','feed_info']) THEN
        RAISE EXCEPTION 'Unsupported source delete relation %',p_table;
    END IF;
    feed_col := CASE WHEN p_table='agencies' THEN 'static_onestop_id' ELSE 'onestop_feed_id' END;
    EXECUTE format('DELETE FROM gtfs.%I t USING gtfs.source_registry s
        WHERE s.source_id=ANY($1) AND t.%I=s.onestop_feed_id AND t.attempt_id=s.attempt_id',
        p_table,feed_col) USING p_sources;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_set_chateau(p_table text,p_sources integer[],p_chateau text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; feed_col text;
BEGIN
    IF p_table IS NULL OR NOT p_table=ANY(ARRAY['agencies','routes','shapes','rail_map_corridors','stops','calendar','calendar_dates','feed_info','trips_compressed','itinerary_pattern','itinerary_pattern_meta','direction_pattern','direction_pattern_meta']) THEN
        RAISE EXCEPTION 'Unsupported source reassignment relation %',p_table;
    END IF;
    feed_col := CASE WHEN p_table='agencies' THEN 'static_onestop_id' ELSE 'onestop_feed_id' END;
    EXECUTE format('UPDATE gtfs.%I t SET chateau=$2 FROM gtfs.source_registry s
        WHERE s.source_id=ANY($1) AND t.%I=s.onestop_feed_id AND t.attempt_id=s.attempt_id
          AND t.chateau IS DISTINCT FROM $2',p_table,feed_col) USING p_sources,p_chateau;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_set_spatial(p_table text,p_source integer,p_allowed boolean)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    IF p_table IS NULL OR NOT p_table=ANY(ARRAY['stops','shapes','rail_map_corridors']) THEN
        RAISE EXCEPTION 'Unsupported source spatial relation %',p_table;
    END IF;
    EXECUTE format('UPDATE gtfs.%I t SET allowed_spatial_query=$2 FROM gtfs.source_registry s
        WHERE s.source_id=$1 AND t.onestop_feed_id=s.onestop_feed_id AND t.attempt_id=s.attempt_id
          AND t.allowed_spatial_query IS DISTINCT FROM $2',p_table) USING p_source,p_allowed;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_hide_corridor_routes(p_source integer,p_routes text[])
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    UPDATE gtfs.rail_map_corridors t SET use_for_map=false FROM gtfs.source_registry s
    WHERE s.source_id=p_source AND t.onestop_feed_id=s.onestop_feed_id AND t.attempt_id=s.attempt_id
      AND t.scope='route' AND t.route_id=ANY(p_routes) AND t.use_for_map;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_refresh_shape_coverage(p_source integer)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    WITH src AS MATERIALIZED (SELECT onestop_feed_id,attempt_id FROM gtfs.source_registry WHERE source_id=p_source),
    covered AS MATERIALIZED (
        SELECT DISTINCT r.route_id FROM gtfs.rail_map_corridors r JOIN src USING(onestop_feed_id,attempt_id)
        WHERE r.scope='route' AND r.route_id IS NOT NULL
    )
    UPDATE gtfs.shapes raw SET rail_segmented=(
        NOT coalesce(raw.stop_to_stop_generated,false)
        AND coalesce(cardinality(raw.routes),0)>0
        AND NOT EXISTS (SELECT 1 FROM unnest(raw.routes) AS r(id)
            WHERE NOT EXISTS (SELECT 1 FROM covered c WHERE c.route_id=r.id))
    ) FROM src WHERE raw.onestop_feed_id=src.onestop_feed_id AND raw.attempt_id=src.attempt_id
      AND raw.route_type IN (0,1,2,5,7,12);
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_set_agency_unified(p_source integer,p_agency text,p_unified text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    UPDATE gtfs.agencies a SET unified_agency_id=p_unified FROM gtfs.source_registry s
    WHERE s.source_id=p_source AND a.static_onestop_id=s.onestop_feed_id AND a.attempt_id=s.attempt_id AND a.agency_id=p_agency;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_set_agency_spatial(p_source integer,p_agency text,p_level0 text[],p_level1 text[],p_bbox geometry)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    UPDATE gtfs.agencies a SET level_0s=p_level0,level_1s=p_level1,bbox=p_bbox FROM gtfs.source_registry s
    WHERE s.source_id=p_source AND a.static_onestop_id=s.onestop_feed_id AND a.attempt_id=s.attempt_id AND a.agency_id=p_agency;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_set_route_slugs(p_sources integer[],p_routes text[],p_slugs text[])
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    IF cardinality(p_sources)<>cardinality(p_routes) OR cardinality(p_sources)<>cardinality(p_slugs) THEN
        RAISE EXCEPTION 'Mismatched route slug batch';
    END IF;
    UPDATE gtfs.routes r SET url_slug_for_unified_agency=u.slug
    FROM unnest(p_sources,p_routes,p_slugs) AS u(source_id,route_id,slug)
    JOIN gtfs.source_registry s USING(source_id)
    WHERE r.onestop_feed_id=s.onestop_feed_id AND r.attempt_id=s.attempt_id AND r.route_id=u.route_id;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE FUNCTION gtfs.source_update_stop_matches(p_source integer,p_stops text[],p_stations bigint[],p_platforms bigint[])
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    IF cardinality(p_stops)<>cardinality(p_stations) OR cardinality(p_stops)<>cardinality(p_platforms) THEN
        RAISE EXCEPTION 'Mismatched stop match batch';
    END IF;
    UPDATE gtfs.stops t SET osm_station_id=u.station_id,osm_platform_id=u.platform_id
    FROM unnest(p_stops,p_stations,p_platforms) AS u(gtfs_id,station_id,platform_id)
    CROSS JOIN gtfs.source_registry s
    WHERE s.source_id=p_source AND t.onestop_feed_id=s.onestop_feed_id AND t.attempt_id=s.attempt_id AND t.gtfs_id=u.gtfs_id;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

-- Operator-only repair for pre-registry historical rows. The recursive index
-- seek reads one row per distinct source, not an entire schedule-sized sort.
-- Run separately, with disk/timeout monitoring, before enabling new writers.
CREATE FUNCTION gtfs.source_reconcile_legacy_table(p_table text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; feed_col text;
BEGIN
    IF p_table IS NULL OR NOT p_table=ANY(ARRAY['trips_compressed','trip_frequencies','itinerary_pattern','itinerary_pattern_meta','direction_pattern','direction_pattern_meta','calendar_dates','calendar','stopsforroute','transfers','rail_map_corridors','shapes','stops','routes','agencies','feed_info','maple_v2_structure','maple_v2_trip_major','maple_v2_stop_unified']) THEN
        RAISE EXCEPTION 'Unsupported legacy source relation %',p_table;
    END IF;
    feed_col := CASE WHEN p_table='agencies' THEN 'static_onestop_id' ELSE 'onestop_feed_id' END;
    EXECUTE format($q$
        WITH RECURSIVE keys(feed,attempt) AS (
            (SELECT %1$I,attempt_id FROM gtfs.%2$I ORDER BY %1$I,attempt_id LIMIT 1)
            UNION ALL
            SELECT k2.feed,k2.attempt FROM keys k
            CROSS JOIN LATERAL (
                SELECT p.%1$I AS feed,p.attempt_id AS attempt FROM gtfs.%2$I p
                WHERE (p.%1$I,p.attempt_id)>(k.feed,k.attempt)
                ORDER BY p.%1$I,p.attempt_id LIMIT 1
            ) k2
        )
        INSERT INTO gtfs.source_registry(onestop_feed_id,attempt_id)
        SELECT feed,attempt FROM keys k WHERE NOT EXISTS (
            SELECT 1 FROM gtfs.source_registry s WHERE s.onestop_feed_id=k.feed AND s.attempt_id=k.attempt
        ) ON CONFLICT (onestop_feed_id,attempt_id) DO NOTHING
    $q$,feed_col,p_table);
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;
REVOKE ALL ON FUNCTION gtfs.source_reconcile_legacy_table(text) FROM PUBLIC;

-- Numeric stage has no duplicate text keys and is session-local. Validate
-- coverage before publishing into the legacy heap, in physical stop order.
CREATE FUNCTION gtfs.source_publish_maple_v2(p_source integer)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE src gtfs.source_registry%ROWTYPE; expected bigint; staged bigint; copied bigint;
BEGIN
    SELECT * INTO STRICT src FROM gtfs.source_registry WHERE source_id=p_source;
    SELECT coalesce(sum(stop_count),0) INTO expected FROM gtfs.maple_v2_structure
    WHERE onestop_feed_id=src.onestop_feed_id AND attempt_id=src.attempt_id;
    SELECT count(*) INTO staged FROM pg_temp.maple_v2_source_stage;
    IF staged<>expected OR EXISTS (SELECT 1 FROM pg_temp.maple_v2_source_stage WHERE source_id IS DISTINCT FROM p_source) THEN
        RAISE EXCEPTION 'Invalid staged v2 source %: staged %, expected %',p_source,staged,expected;
    END IF;
    IF expected=0 THEN RETURN 0; END IF;
    IF EXISTS (
        SELECT 1 FROM gtfs.maple_v2_structure s
        LEFT JOIN (SELECT structure_id,count(*) AS n,min(stop_index) AS lo,max(stop_index) AS hi
                   FROM pg_temp.maple_v2_source_stage GROUP BY structure_id) q USING(structure_id)
        WHERE s.onestop_feed_id=src.onestop_feed_id AND s.attempt_id=src.attempt_id
          AND (q.n IS DISTINCT FROM s.stop_count::bigint OR q.lo IS DISTINCT FROM 0 OR q.hi IS DISTINCT FROM s.stop_count-1)
    ) THEN RAISE EXCEPTION 'Invalid staged v2 structure coverage for source %',p_source; END IF;
    INSERT INTO gtfs.maple_v2_stop_unified(onestop_feed_id,attempt_id,structure_id,stop_index,
        base,unit,bit_width,payload,exception_indices,exception_arrivals,exception_departures,exception_interpolated,
        min_departure_offset,max_departure_offset,stop_id,gtfs_stop_sequence,metadata)
    SELECT src.onestop_feed_id,src.attempt_id,structure_id,stop_index,
        base,unit,bit_width,payload,exception_indices,exception_arrivals,exception_departures,exception_interpolated,
        min_departure_offset,max_departure_offset,stop_id,gtfs_stop_sequence,metadata
    FROM pg_temp.maple_v2_source_stage ORDER BY stop_id,structure_id,stop_index;
    GET DIAGNOSTICS copied=ROW_COUNT;
    IF copied<>expected THEN RAISE EXCEPTION 'Unified publication copied %, expected %',copied,expected; END IF;
    RETURN copied;
END $$;
