CREATE INDEX CONCURRENTLY IF NOT EXISTS shapes_linestring_index_ferry
    ON gtfs.shapes USING GIST (linestring)
    WHERE route_type = 4 AND allowed_spatial_query = true;
