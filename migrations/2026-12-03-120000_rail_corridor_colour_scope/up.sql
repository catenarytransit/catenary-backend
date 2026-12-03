-- A feed-wide colour group can span multiple agencies, so no single
-- agency_id can truthfully describe its geometry. Keep the operator scope
-- and route scope contracts unchanged.
ALTER TABLE gtfs.rail_map_corridors
    DROP CONSTRAINT rail_map_corridors_scope_check,
    DROP CONSTRAINT rail_map_corridors_check,
    ADD CONSTRAINT rail_map_corridors_scope_check
        CHECK (scope IN ('route', 'operator', 'operator_map', 'colour_map')),
    ADD CONSTRAINT rail_map_corridors_check
        CHECK (
            (scope = 'route' AND route_id IS NOT NULL)
            OR (scope IN ('operator', 'operator_map') AND route_id IS NULL AND agency_id IS NOT NULL)
            OR (scope = 'colour_map' AND route_id IS NULL AND agency_id IS NULL)
        );
