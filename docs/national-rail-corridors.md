# National Rail corridors at every zoom

Unified intercity uses z9/z11 precomputed geometries through z11.
From z12 through z22, tiles intersecting the supplied Great Britain polygon's
bounding rectangle (-8.2619451, 49.2112376, 2.8512064, 60.1961343), including the
MVT buffer, also query National Rail (f-networkrail) displayed corridors at full
stored resolution. Other feeds retain the existing detail path; local rail is
unchanged. Legacy intercity tiles also include National Rail corridors in GB.

Maple suppresses raw shapes only when every associated route and source shape
is represented in both the route and display corridor sets. Synthetic,
unrepresented, and out-of-envelope shapes remain spatially enabled. This is a
membership check rather than a geometric equivalence proof; inspect map
continuity before deployment. Original shape IDs and geometry are preserved.
Route taps use displayed corridor memberships, and offline graph generation
can still read the raw shapes.

Deploy the migration and updated Birch/Maple together. Old Birch detail tiles
cannot render hidden shapes. Existing migrated corridor rows may lack complete
source memberships; reingest f-networkrail to maximise coverage. The migration
invalidates legacy and unified intercity tile caches. The TileJSON maximum
remains 15 (clients can overzoom), while direct tile requests support up to 22.

Check coverage and index size:
```sql
SELECT attempt_id, allowed_spatial_query, rail_segmented, count(*)
FROM gtfs.shapes
WHERE onestop_feed_id = 'f-networkrail' AND route_type = 2
GROUP BY 1,2,3 ORDER BY 1,2,3;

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
and direct trip lookups. Decode MVTs to confirm covered National Rail features
are segments, other feeds retain detail geometry and Paris is unchanged.
Compare payload bytes and query plans before/after.

## Rail graph stack safety

The canonical union-find root traversal is iterative, preserving station
identity precedence and refusing to merge distinct stations. A 200,000-node
parent-chain regression test exercises path compression on a 128 KiB thread
stack. Reingest f-trenitalia~netex to confirm the real operator-wide graph
completes; the production log did not include a symbolized stack trace.
