-- After physical cutover the unique candidate has been renamed to the PK.
DROP INDEX CONCURRENTLY IF EXISTS gtfs.trips_compressed_source_itin_trip_idx;
