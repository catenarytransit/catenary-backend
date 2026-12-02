-- The preceding migration copied all legacy rows into rail_map_corridors.
-- Refuse to drop if any currently active legacy group still has active raw
-- shapes for the same attempt but no active replacement group. Compare group
-- identity rather than segment IDs because compaction changes the IDs.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM gtfs.rail_shape_segments old
        WHERE old.allowed_spatial_query
          AND EXISTS (
              SELECT 1 FROM gtfs.shapes raw
              WHERE raw.onestop_feed_id = old.onestop_feed_id
                AND raw.attempt_id = old.attempt_id
                AND raw.allowed_spatial_query
          )
          AND NOT EXISTS (
              SELECT 1 FROM gtfs.rail_map_corridors new
              WHERE new.onestop_feed_id = old.onestop_feed_id
                AND new.attempt_id = old.attempt_id
                AND new.scope = old.scope
                AND new.group_id = old.group_id
                AND new.route_type = old.route_type
                AND new.allowed_spatial_query
          )
    ) THEN
        RAISE EXCEPTION 'Active legacy rail groups missing from rail_map_corridors; finish corridor cutover before dropping segments';
    END IF;
END $$;

-- No CASCADE: fail safely if an unexpected database dependency remains.
DROP TABLE gtfs.rail_shape_segments;
