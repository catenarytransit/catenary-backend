-- Restore raw map visibility only for the active attempt, as identified by
-- its stops. Inactive and in-progress attempts must stay disabled.
UPDATE gtfs.shapes s
SET allowed_spatial_query = true
WHERE s.onestop_feed_id = 'f-networkrail'
  AND NOT s.allowed_spatial_query
  AND EXISTS (
      SELECT 1 FROM gtfs.stops st
      WHERE st.onestop_feed_id = s.onestop_feed_id
        AND st.attempt_id = s.attempt_id AND st.allowed_spatial_query
  );

-- Restore the original overview coverage policy for attempts imported
-- while the corridor-only optimisation was active.
WITH covered AS MATERIALIZED (
    SELECT DISTINCT attempt_id, route_id
    FROM gtfs.rail_map_corridors
    WHERE onestop_feed_id = 'f-networkrail'
      AND allowed_spatial_query AND scope = 'route' AND route_id IS NOT NULL
)
UPDATE gtfs.shapes raw
SET rail_segmented = (
    NOT coalesce(raw.stop_to_stop_generated, false)
    AND coalesce(cardinality(raw.routes), 0) > 0
    AND NOT EXISTS (
        SELECT 1 FROM unnest(raw.routes) AS r(id)
        WHERE NOT EXISTS (
            SELECT 1 FROM covered c
            WHERE c.attempt_id = raw.attempt_id AND c.route_id = r.id
        )
    )
)
WHERE raw.onestop_feed_id = 'f-networkrail'
  AND raw.allowed_spatial_query
  AND raw.route_type IN (0,1,2,5,7,12);

DELETE FROM gtfs.tile_storage
WHERE category IN (1,2,5,6)
   OR (category = 3 AND EXISTS (
       SELECT 1 FROM gtfs.shapes WHERE onestop_feed_id = 'f-networkrail'
         AND route_type IN (3,11,200)
   ))
   OR (category = 4 AND EXISTS (
       SELECT 1 FROM gtfs.shapes WHERE onestop_feed_id = 'f-networkrail'
         AND route_type = 4
   ));
ANALYZE gtfs.shapes;
