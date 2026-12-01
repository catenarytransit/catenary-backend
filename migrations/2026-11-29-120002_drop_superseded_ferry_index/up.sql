-- The catch-all other layer supersedes the ferry-specific index.
-- Execute this separately so DROP INDEX CONCURRENTLY is never batched.
DROP INDEX CONCURRENTLY IF EXISTS gtfs.shapes_linestring_index_ferry;
