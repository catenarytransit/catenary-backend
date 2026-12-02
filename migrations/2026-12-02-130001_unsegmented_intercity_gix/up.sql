CREATE INDEX CONCURRENTLY IF NOT EXISTS shapes_unsegmented_intercity_gix ON gtfs.shapes USING gist (linestring) WHERE allowed_spatial_query AND NOT rail_segmented AND route_type = 2;
