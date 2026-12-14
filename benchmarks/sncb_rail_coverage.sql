-- Sample unchanged per-route corridors, including both endpoints. Compare
-- against map-visible geometry carrying the SAME route, not another service
-- that happens to cross the location. The 1 m allowance accommodates metric
-- approximations in rail_graph.rs; this is a sampled test, not a proof.
WITH samples AS MATERIALIZED (
    SELECT r.route_id,
           ST_LineInterpolatePoint(r.linestring, i::double precision / n.steps) AS point
    FROM gtfs.rail_map_corridors r
    CROSS JOIN LATERAL (
        SELECT GREATEST(1, CEIL(r.length_m / 100.0)::integer) AS steps
    ) n
    CROSS JOIN LATERAL generate_series(0, n.steps) AS g(i)
    WHERE r.onestop_feed_id = 'f-sncb'
      AND r.scope = 'route'
      AND r.allowed_spatial_query
      AND r.route_type = 2
), checked AS (
    SELECT EXISTS (
        SELECT 1 FROM gtfs.rail_map_corridors c
        WHERE c.onestop_feed_id = 'f-sncb'
          AND c.allowed_spatial_query AND c.use_for_map AND c.route_type = 2
          AND s.route_id = ANY(c.routes)
          -- Geographic envelope is wider than 31 m across Belgium; use the
          -- existing partial GiST index before the precise geography check.
          AND c.linestring && ST_Expand(s.point, 0.001)
          AND ST_DWithin(c.linestring::geography, s.point::geography, 31.0)
    ) AS covered
    FROM samples s
)
SELECT count(*) AS samples, count(*) FILTER (WHERE NOT covered) AS uncovered
FROM checked;
