CREATE TABLE gtfs.rail_map_corridors (
 onestop_feed_id text NOT NULL, attempt_id text NOT NULL, chateau text NOT NULL,
 scope text NOT NULL CHECK (scope IN ('route','operator','operator_map')),
 group_id text NOT NULL, segment_id text NOT NULL, route_id text, agency_id text,
 route_type smallint NOT NULL CHECK (route_type IN (0,1,2,5,7,12)),
 routes text[] NOT NULL CHECK (cardinality(routes)>0), route_label text, color text, text_color text,
 from_station_id text, to_station_id text, from_node_id text NOT NULL, to_node_id text NOT NULL,
 source_shape_id text, length_m double precision NOT NULL CHECK (length_m>0),
 linestring geometry(LineString,4326) NOT NULL CHECK (ST_NPoints(linestring)>=2),
 stop_to_stop_generated boolean NOT NULL, allowed_spatial_query boolean NOT NULL DEFAULT false,
 use_for_map boolean NOT NULL DEFAULT false,
 PRIMARY KEY (onestop_feed_id,attempt_id,scope,group_id,route_type,segment_id),
 CHECK ((scope='route' AND route_id IS NOT NULL) OR (scope<>'route' AND route_id IS NULL AND agency_id IS NOT NULL))
);
CREATE INDEX rail_corridors_rail_gix ON gtfs.rail_map_corridors USING gist (linestring)
 WHERE allowed_spatial_query AND use_for_map AND route_type=2;
CREATE INDEX rail_corridors_metro_gix ON gtfs.rail_map_corridors USING gist (linestring)
 WHERE allowed_spatial_query AND use_for_map AND route_type IN (0,1,5,7,12);
CREATE INDEX rail_corridors_operator_idx ON gtfs.rail_map_corridors (onestop_feed_id,attempt_id,agency_id,route_type) WHERE scope='operator';
CREATE INDEX rail_corridors_route_coverage_idx ON gtfs.rail_map_corridors (onestop_feed_id,attempt_id,route_id) WHERE scope='route' AND allowed_spatial_query;

-- Preserve existing coverage and diagnostics during the cutover. Subsequent Maple ingestions compact these rows.
INSERT INTO gtfs.rail_map_corridors SELECT * FROM gtfs.rail_shape_segments;
ANALYZE gtfs.rail_map_corridors;
DELETE FROM gtfs.tile_storage WHERE category IN (5,6);
