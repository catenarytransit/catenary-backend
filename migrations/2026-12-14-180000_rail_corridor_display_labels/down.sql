-- Membership cannot be reconstructed exactly without reingesting Trenitalia.
-- Restore raw-map fallback before removing membership-free corridors.
UPDATE gtfs.shapes SET rail_segmented=false
WHERE onestop_feed_id='f-trenitalia~netex' AND rail_segmented;
DELETE FROM gtfs.rail_map_corridors WHERE onestop_feed_id='f-trenitalia~netex';
ALTER TABLE gtfs.rail_map_corridors DROP CONSTRAINT rail_map_corridors_routes_check;
ALTER TABLE gtfs.rail_map_corridors ADD CONSTRAINT rail_map_corridors_routes_check
    CHECK (cardinality(routes)>0);
DROP FUNCTION gtfs.source_set_operator_shape_coverage(integer,text[]);
DELETE FROM gtfs.tile_storage WHERE category IN (1,2,5,6);
-- Passenger-facing labels are intentionally retained on rollback.
