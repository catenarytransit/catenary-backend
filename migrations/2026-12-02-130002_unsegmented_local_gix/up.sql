CREATE INDEX CONCURRENTLY IF NOT EXISTS shapes_unsegmented_local_gix ON gtfs.shapes USING gist (linestring) WHERE allowed_spatial_query AND NOT rail_segmented AND route_type IN (0,1,5,7,12);
