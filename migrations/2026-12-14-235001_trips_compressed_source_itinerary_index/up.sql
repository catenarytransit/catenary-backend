-- One statement: Diesel sends the SQL as a batch. Reuse a manually built index.
CREATE INDEX CONCURRENTLY IF NOT EXISTS trips_compressed_source_itin_trip_idx
    ON gtfs.trips_compressed (source_id, itinerary_pattern_id, trip_id);
