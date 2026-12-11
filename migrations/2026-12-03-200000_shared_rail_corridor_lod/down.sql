DELETE FROM gtfs.tile_storage WHERE category IN (5,6);
DROP INDEX gtfs.rail_corridors_map_gix;
ALTER TABLE gtfs.rail_map_corridors
    DROP COLUMN geom_z9, DROP COLUMN geom_z11,
    DROP COLUMN route_members, DROP COLUMN source_shape_ids;
