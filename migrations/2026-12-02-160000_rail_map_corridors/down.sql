-- New attempts may have corridors but no legacy segments. Restore raw fallback on rollback.
UPDATE gtfs.shapes SET rail_segmented = false WHERE rail_segmented;
DELETE FROM gtfs.tile_storage WHERE category IN (5,6);
DROP TABLE gtfs.rail_map_corridors;
