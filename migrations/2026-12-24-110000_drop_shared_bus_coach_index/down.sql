-- Restore the original shared bus/coach index and its exact predicate.
CREATE INDEX CONCURRENTLY shapes_linestring_bus
    ON gtfs.shapes USING GIST (linestring)
    WHERE route_type IN (3,11,200) AND allowed_spatial_query = true;
