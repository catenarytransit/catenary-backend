# National Rail corridors at every zoom

Unified intercity uses z9/z11 precomputed geometries through z11.
From z12 through z22, tiles intersecting the supplied Great Britain polygon's
bounding rectangle (-8.2619451, 49.2112376, 2.8512064, 60.1961343), including the
MVT buffer, also query National Rail (f-networkrail) displayed corridors at full
stored resolution. The same feed-specific rule covers local-rail corridors
if present. Other feeds retain the existing detail path. Legacy rail tiles
also include National Rail corridors in GB.

Every original shape for f-networkrail has allowed_spatial_query=false,
regardless of its route type, attempt or coverage. The migration is a simple
feed-filtered UPDATE; Maple never enables this flag and skips the normal
rail_segmented calculation for this feed. No function, coverage join or
membership expansion is used for the National Rail visibility policy.
Original shape IDs and geometry are preserved for exact lookup, route taps
use displayed corridors and offline graph generation uses active stops to
identify the attempt. There is deliberately no raw map fallback: missing,
synthetic-only, non-rail or out-of-region geometry without a corresponding
displayed corridor will not appear in the raw tile layer.

Deploy the migration and updated Birch/Maple together. Old Birch detail tiles
cannot render hidden shapes. Confirm the active attempt has adequate
corridor coverage before switching; reingest f-networkrail if required.
The migration invalidates legacy and unified rail tile caches. The TileJSON
maximum remains 15 (clients can overzoom), while direct tiles support up to 22.

Check that the migration and future ingestion leave no visible raw shapes,
and inspect index size:
```sql
SELECT count(*) AS unexpectedly_visible_raw_shapes
FROM gtfs.shapes
WHERE onestop_feed_id = 'f-networkrail' AND allowed_spatial_query;
-- Expected: 0

SELECT attempt_id, route_type, count(*) AS displayed_corridors
FROM gtfs.rail_map_corridors
WHERE onestop_feed_id = 'f-networkrail' AND allowed_spatial_query AND use_for_map
GROUP BY 1,2 ORDER BY 1,2;

SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid))
FROM pg_stat_user_indexes
WHERE schemaname = 'gtfs' AND relname = 'shapes'
ORDER BY pg_relation_size(indexrelid) DESC;
```

Partial GiST indexes lose hidden entries after vacuum, but their allocated
size may not shrink automatically. If warranted, run
`REINDEX INDEX CONCURRENTLY gtfs.shapes_linestring_index_intercity_rail;`
outside a transaction. Unfiltered indexes, if present, are unaffected.

Smoke test /shapes_intercity_rail_v2/12/2046/1362 (London),
/shapes_intercity_rail_v2/15/16093/10211 (Edinburgh), and
/shapes_intercity_rail_v2/12/2074/1409 (Paris), plus legacy tiles, route taps
and direct trip lookups. Decode MVTs to confirm all National Rail map features
are segments, other feeds retain detail geometry and Paris is unchanged.
Compare payload bytes and query plans before/after.

## Rail graph stack safety

The canonical union-find root traversal is iterative, preserving station
identity precedence and refusing to merge distinct stations. A 200,000-node
parent-chain regression test exercises path compression on a 128 KiB thread
stack. Reingest f-trenitalia~netex to confirm the real operator-wide graph
completes; the production log did not include a symbolized stack trace.
