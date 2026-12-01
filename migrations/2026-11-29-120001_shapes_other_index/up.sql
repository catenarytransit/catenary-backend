-- Separate migration to keep CREATE INDEX CONCURRENTLY out of an implicit
-- multi-statement transaction block.
-- Predicate and NOT IN ordering must match MapLayerCategory::Other.sql_predicate().
CREATE INDEX CONCURRENTLY IF NOT EXISTS shapes_linestring_other
    ON gtfs.shapes USING GIST (linestring)
    WHERE route_type NOT IN (2,0,1,5,7,12,3,11,200) AND allowed_spatial_query = true;
