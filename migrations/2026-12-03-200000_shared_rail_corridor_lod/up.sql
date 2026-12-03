-- Existing rows are backfilled; generated geometries are maintained on every insert.
ALTER TABLE gtfs.rail_map_corridors
    ADD COLUMN route_members jsonb NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN source_shape_ids text[] NOT NULL DEFAULT '{}',
    ADD COLUMN geom_z9 geometry(LineString,3857) GENERATED ALWAYS AS
      (ST_Simplify(ST_Transform(linestring,3857),75.0,true)) STORED,
    ADD COLUMN geom_z11 geometry(LineString,3857) GENERATED ALWAYS AS
      (ST_Simplify(ST_Transform(linestring,3857),20.0,true)) STORED,
    ADD CONSTRAINT rail_corridor_members_array CHECK (jsonb_typeof(route_members)='array');

UPDATE gtfs.rail_map_corridors c
SET source_shape_ids = CASE WHEN c.source_shape_id IS NULL THEN '{}'::text[] ELSE ARRAY[c.source_shape_id] END,
    route_members = COALESCE((
        SELECT jsonb_agg(jsonb_build_object(
            'route_id', ids.route_id, 'route_label', COALESCE(NULLIF(r.short_name,''),r.long_name,ids.route_id),
            'short_name',r.short_name,'long_name',r.long_name,'color',r.color,
            'text_color',r.text_color,'agency_id',r.agency_id) ORDER BY ids.route_id)
        FROM (SELECT DISTINCT unnest(c.routes) AS route_id) ids
        LEFT JOIN gtfs.routes r ON r.onestop_feed_id=c.onestop_feed_id
          AND r.attempt_id=c.attempt_id AND r.route_id=ids.route_id
        WHERE ids.route_id IS NOT NULL
    ), '[]'::jsonb);

CREATE INDEX rail_corridors_z9_gix ON gtfs.rail_map_corridors USING gist(geom_z9)
  WHERE allowed_spatial_query AND use_for_map;
CREATE INDEX rail_corridors_z11_gix ON gtfs.rail_map_corridors USING gist(geom_z11)
  WHERE allowed_spatial_query AND use_for_map;
CREATE INDEX rail_corridors_map_gix ON gtfs.rail_map_corridors USING gist(linestring)
  WHERE allowed_spatial_query AND use_for_map;
CREATE INDEX rail_corridors_active_z9_gix ON gtfs.rail_map_corridors USING gist(geom_z9)
  WHERE allowed_spatial_query;
CREATE INDEX rail_corridors_active_z11_gix ON gtfs.rail_map_corridors USING gist(geom_z11)
  WHERE allowed_spatial_query;
ANALYZE gtfs.rail_map_corridors;
DELETE FROM gtfs.tile_storage WHERE category IN (5,6);
