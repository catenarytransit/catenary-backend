CREATE INDEX CONCURRENTLY IF NOT EXISTS rail_corridors_local_z11_gix
    ON gtfs.rail_map_corridors USING gist (geom_z11)
    WHERE allowed_spatial_query AND use_for_map AND route_type IN (0,1,5,7,12);
