-- Restore the per-route map geometry before removing colour groups.
UPDATE gtfs.rail_map_corridors AS r
SET use_for_map = true
WHERE r.scope = 'route' AND NOT r.use_for_map
  AND EXISTS (
      SELECT 1 FROM gtfs.rail_map_corridors AS c
      WHERE c.scope = 'colour_map'
        AND c.onestop_feed_id = r.onestop_feed_id
        AND c.attempt_id = r.attempt_id
        AND c.route_type = r.route_type
        AND r.route_id = ANY(c.routes)
  );

DELETE FROM gtfs.rail_map_corridors WHERE scope = 'colour_map';

ALTER TABLE gtfs.rail_map_corridors
    DROP CONSTRAINT rail_map_corridors_scope_check,
    DROP CONSTRAINT rail_map_corridors_check,
    ADD CONSTRAINT rail_map_corridors_scope_check
        CHECK (scope IN ('route', 'operator', 'operator_map')),
    ADD CONSTRAINT rail_map_corridors_check
        CHECK ((scope = 'route' AND route_id IS NOT NULL)
            OR (scope <> 'route' AND route_id IS NULL AND agency_id IS NOT NULL));

DELETE FROM gtfs.tile_storage WHERE category IN (5, 6);
