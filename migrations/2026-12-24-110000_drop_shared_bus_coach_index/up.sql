-- Retain the dedicated shapes_linestring_bus_only and shapes_linestring_coach indexes.
DROP INDEX CONCURRENTLY IF EXISTS gtfs.shapes_linestring_bus;
