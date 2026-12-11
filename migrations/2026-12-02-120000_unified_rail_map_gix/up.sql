CREATE INDEX CONCURRENTLY IF NOT EXISTS rail_segments_map_gix ON gtfs.rail_shape_segments USING gist (linestring) WHERE allowed_spatial_query AND use_for_map;
