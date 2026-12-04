-- Preserve original trip geometry; only suppress covered map shapes.
-- The same function is called during Maple's feed promotion transaction.
CREATE FUNCTION gtfs.hide_networkrail_covered_shapes(active_attempt text)
RETURNS void LANGUAGE sql AS $$
    WITH source_coverage AS MATERIALIZED (
        SELECT DISTINCT c.route_id, ids.shape_id
        FROM gtfs.rail_map_corridors c
        CROSS JOIN LATERAL unnest(c.source_shape_ids) AS ids(shape_id)
        WHERE c.onestop_feed_id = 'f-networkrail'
          AND c.attempt_id = active_attempt
          AND c.allowed_spatial_query AND c.route_type = 2
          AND c.scope = 'route' AND c.route_id IS NOT NULL
          AND ids.shape_id IS NOT NULL
    ), map_coverage AS MATERIALIZED (
        SELECT DISTINCT r.route_id, ids.shape_id
        FROM gtfs.rail_map_corridors c
        CROSS JOIN LATERAL unnest(c.routes) AS r(route_id)
        CROSS JOIN LATERAL unnest(c.source_shape_ids) AS ids(shape_id)
        WHERE c.onestop_feed_id = 'f-networkrail'
          AND c.attempt_id = active_attempt
          AND c.allowed_spatial_query AND c.use_for_map AND c.route_type = 2
    ), covered AS MATERIALIZED (
        SELECT s.route_id, s.shape_id
        FROM source_coverage s
        JOIN map_coverage m USING (route_id, shape_id)
    ), visibility AS MATERIALIZED (
        SELECT s.shape_id,
            (NOT coalesce(s.stop_to_stop_generated, false)
             AND coalesce(cardinality(s.routes), 0) > 0
             AND s.linestring @ ST_MakeEnvelope(-8.2619451,49.2112376,2.8512064,60.1961343,4326)
             AND NOT EXISTS (
                 SELECT 1 FROM unnest(s.routes) AS r(route_id)
                 WHERE NOT EXISTS (
                     SELECT 1 FROM covered c
                     WHERE c.route_id = r.route_id AND c.shape_id = s.shape_id
                 )
             )) AS covered
        FROM gtfs.shapes s
        WHERE s.onestop_feed_id = 'f-networkrail'
          AND s.attempt_id = active_attempt AND s.route_type = 2
          AND s.allowed_spatial_query
    )
    UPDATE gtfs.shapes s
    SET rail_segmented = v.covered,
        allowed_spatial_query = NOT v.covered
    FROM visibility v
    WHERE s.onestop_feed_id = 'f-networkrail'
      AND s.attempt_id = active_attempt AND s.shape_id = v.shape_id
      AND s.route_type = 2 AND s.allowed_spatial_query
      AND (s.rail_segmented IS DISTINCT FROM v.covered OR v.covered);
$$;

-- Backfill only attempts with currently visible raw shapes.
SELECT gtfs.hide_networkrail_covered_shapes(attempt_id)
FROM (
    SELECT DISTINCT attempt_id
    FROM gtfs.shapes
    WHERE onestop_feed_id = 'f-networkrail' AND route_type = 2
      AND allowed_spatial_query
) active;

DELETE FROM gtfs.tile_storage WHERE category IN (1,5);
ANALYZE gtfs.shapes;
