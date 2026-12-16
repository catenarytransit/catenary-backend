-- National Rail is corridor-only for spatial queries. Keep every original
-- shape and its geometry for exact trip/shape lookup.
UPDATE gtfs.shapes
SET allowed_spatial_query = false
WHERE onestop_feed_id = 'f-networkrail'
  AND allowed_spatial_query = true;

-- Invalidate existing raw/combined rail tiles. Also invalidate bus/ferry
-- categories if the feed contains shapes in those categories.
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
