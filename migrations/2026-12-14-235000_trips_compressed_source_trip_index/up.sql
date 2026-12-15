-- One statement: Diesel sends the SQL as a batch. Reuse a manually built index.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS trips_compressed_source_trip_uidx
    ON gtfs.trips_compressed (source_id, trip_id);
