-- Build the coach index separately: PostgreSQL rejects CREATE INDEX CONCURRENTLY
-- when several SQL statements are sent together as one implicit transaction.
-- Keep this statement in its own nontransactional Diesel migration.
-- Predicate must match MapLayerCategory::Coach.sql_predicate().
CREATE INDEX CONCURRENTLY IF NOT EXISTS shapes_linestring_coach
    ON gtfs.shapes USING GIST (linestring)
    WHERE route_type = 200 AND allowed_spatial_query = true;
