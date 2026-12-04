-- Restore raw visibility only for active National Rail corridor attempts.
UPDATE gtfs.shapes s
SET allowed_spatial_query = true
WHERE s.onestop_feed_id = 'f-networkrail'
  AND s.route_type = 2 AND s.rail_segmented AND NOT s.allowed_spatial_query
  AND EXISTS (
      SELECT 1 FROM gtfs.rail_map_corridors c
      WHERE c.onestop_feed_id = s.onestop_feed_id AND c.attempt_id = s.attempt_id
        AND c.allowed_spatial_query AND c.use_for_map AND c.route_type = 2
  );
DROP FUNCTION gtfs.hide_networkrail_covered_shapes(text);
DELETE FROM gtfs.tile_storage WHERE category IN (1,5);
ANALYZE gtfs.shapes;
