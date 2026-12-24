-- Match the bus tile query in Birch; exclude coach and unassociated shapes.
-- Keep the broader existing index for queries without the routes predicate.
CREATE INDEX CONCURRENTLY shapes_linestring_bus_only
    ON gtfs.shapes USING GIST (linestring)
    WHERE route_type IN (3,11)
      AND allowed_spatial_query = true
      AND routes != '{}';
