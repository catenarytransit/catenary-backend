-- Trenitalia keeps operator map geometry only. Raw GTFS tables remain intact.
ALTER TABLE gtfs.rail_map_corridors
    DROP CONSTRAINT rail_map_corridors_routes_check;

DELETE FROM gtfs.rail_map_corridors
WHERE onestop_feed_id = 'f-trenitalia~netex' AND scope <> 'operator_map';

UPDATE gtfs.rail_map_corridors
SET routes = ARRAY[]::text[], route_members = '[]'::jsonb
WHERE onestop_feed_id = 'f-trenitalia~netex'
  AND (cardinality(routes) <> 0 OR route_members <> '[]'::jsonb);

ALTER TABLE gtfs.rail_map_corridors
    ADD CONSTRAINT rail_map_corridors_routes_check CHECK (
        CASE WHEN onestop_feed_id = 'f-trenitalia~netex'
            THEN scope = 'operator_map' AND route_id IS NULL
                 AND cardinality(routes) = 0 AND route_members = '[]'::jsonb
            ELSE cardinality(routes) > 0 END
    );

-- Route IDs are transient arguments used solely to preserve raw shape fallback.
CREATE FUNCTION gtfs.source_set_operator_shape_coverage(p_source integer,p_routes text[])
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    UPDATE gtfs.shapes raw SET rail_segmented = (
        NOT coalesce(raw.stop_to_stop_generated,false)
        AND coalesce(cardinality(raw.routes),0)>0
        AND NOT EXISTS (SELECT 1 FROM unnest(raw.routes) AS r(id)
                        WHERE r.id IS NULL OR NOT (r.id = ANY(p_routes)))
    )
    FROM gtfs.source_registry src
    WHERE src.source_id=p_source AND src.onestop_feed_id='f-trenitalia~netex'
      AND raw.onestop_feed_id=src.onestop_feed_id AND raw.attempt_id=src.attempt_id
      AND raw.route_type IN (0,1,2,5,7,12);
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

-- Existing shared map labels can be repaired from their stored member names.
WITH labels AS (
    SELECT c.onestop_feed_id,c.attempt_id,c.scope,c.group_id,c.route_type,c.segment_id,
           COALESCE(names.short_label,names.long_label) AS label
    FROM gtfs.rail_map_corridors c
    CROSS JOIN LATERAL (
        SELECT string_agg(DISTINCT NULLIF(btrim(m->>'short_name'),''), ', '
                          ORDER BY NULLIF(btrim(m->>'short_name'),'')) AS short_label,
               string_agg(DISTINCT NULLIF(btrim(m->>'long_name'),''), ', '
                          ORDER BY NULLIF(btrim(m->>'long_name'),'')) AS long_label
        FROM jsonb_array_elements(c.route_members) m
    ) names
    WHERE c.scope IN ('colour_map','operator_map')
      AND c.onestop_feed_id NOT IN ('f-networkrail','f-trenitalia~netex','f-sncb')
)
UPDATE gtfs.rail_map_corridors c SET route_label = l.label
FROM labels l
WHERE (c.onestop_feed_id,c.attempt_id,c.scope,c.group_id,c.route_type,c.segment_id)
    = (l.onestop_feed_id,l.attempt_id,l.scope,l.group_id,l.route_type,l.segment_id)
  AND l.label IS NOT NULL AND c.route_label IS DISTINCT FROM l.label;

DELETE FROM gtfs.tile_storage WHERE category IN (1,2,5,6);
