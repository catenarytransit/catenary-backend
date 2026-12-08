# Edelweiss response metadata

`debugOutput.timings.metadata_ms` measures metadata key collection, worker queueing,
connection establishment, PostgreSQL queries and row/shape decoding. Previously it
also included OSR street geometry reconstruction and JSON assembly. The new
`response_build_ms` measures that entire response-building phase, **including**
metadata; do not add it to `metadata_ms` when calculating totals.

Only trips present in returned journeys are queried. Keys are deduplicated with
the compiled feed/attempt/trip identity, then grouped by chateau. One batch runs
per chateau on a dedicated four-thread Rayon pool shared by all HTTP requests.
At most four metadata database operations run simultaneously in this process. Cache hits bypass the worker pool entirely. A process-local FIFO cache retains complete public trip metadata for up to 30 seconds, with 4,096 entries and a 16 KiB estimated payload limit per entry (approximately 64 MiB of payload plus container/allocator overhead). Missing/incomplete entries and oversized shapes are not retained. Database URL, chateau, trip, route and geometry mode scope the cache; compiled attempts remain response correlation keys. The TTL bounds cache reuse after import changes; there is no immediate invalidation. Concurrent cold requests can still duplicate work. Within one batch, shared public trip identities are queried once and expanded back to compiled response identities.
Each of the four workers reuses its PostgreSQL connection, discarding it on
query error. Slow successful batches log queue, connection, query and decoding
milliseconds separately. SQL errors retain the chateau context and fail the
request as before.

Trip, route and agency candidates use chateau and public GTFS IDs only. Compiled feed and attempt IDs are response correlation keys, not lookup filters or ranking preferences. The current SQL uses LIMIT 1 with no import-status ranking. Duplicate public IDs within a chateau may resolve to a different feed or attempt; this patch does not change that selection policy.

Parameterized lateral lookups probe the physical trip and route tables by
chateau and public GTFS ID. No import registry or ranking query is executed. Once a trip is selected, its physical feed/attempt provenance keeps pattern and shape joins unambiguous and permits full primary-key probes. Agency lookup is chateau-scoped. GTFS agency and shape IDs can repeat between feeds and attempts.
Non-detailed responses retain shape color fallbacks but skip `ST_AsGeoJSON` and
shape transfer/decoding.

WebSocket snapshots are timetable-only (`enrichmentPending: true`); the final
complete response performs PostgreSQL enrichment and requested geometry after
all routing searches (`enrichmentPending: false`). HTTP remains fully enriched.
The response query bypasses the source-registry and Gentian compatibility
views. Each distinct selected pattern first probes the physical Maple v2
trip-major unique key. If present, the unified stop table is read by its
structure key; only the first departure offset is decoded, including sparse
exceptions. Otherwise, the legacy itinerary_pattern primary key is used.
The branches are mutually exclusive. This requires the unified-stop contract
migration (2026-11-28-101000) to be deployed; do not deploy against a partially
backfilled transitional schema. Direction-pattern compaction is independent:
the query reads only direction_pattern_meta, not direction_pattern rows.
No compiled attempt filter is added.

## Existing indexes

No migration is needed. These indexes already exist in the migration history:

| Lookup | Index |
| --- | --- |
| Trip candidate | `trips_compressed_idx_chateau_id_trip_id (chateau, trip_id)` |
| Route candidate | `idx_chateau_route (chateau, route_id)` |
| Agency candidate | `idx_agencies_chateau_agency_id (chateau, agency_id)` |
| Itinerary pattern | `itinerary_pattern_meta` primary key `(onestop_feed_id, attempt_id, itinerary_pattern_id)` |
| Maple v2 pattern | `maple_v2_trip_major` unique key `(onestop_feed_id, attempt_id, itinerary_pattern_id)` |
| Maple v2 stops | `maple_v2_stop_unified` primary key `(onestop_feed_id, attempt_id, structure_id, stop_index)` |
| Legacy stops | `itinerary_pattern` primary key `(onestop_feed_id, attempt_id, itinerary_pattern_id, stop_sequence)` |
| Direction pattern | `direction_pattern_meta` primary key `(onestop_feed_id, attempt_id, direction_pattern_id)` |
| Shape | `shapes` primary key `(onestop_feed_id, attempt_id, shape_id)` |

The previous query also contained chateau/GTFS ID predicates and could use these
indexes. A repository inspection cannot prove which plans the deployed database
uses, nor quantify a production speedup. Verify deployed migrations, table
statistics and `EXPLAIN (ANALYZE, BUFFERS)` for representative batches before
attributing remaining latency to an index. Use the six parameters in
`metadata_for_chateau`: chateau, compiled feeds, compiled attempts, trip IDs,
route IDs and the detailed-geometry flag. Compare detailed on/off and multiple
chateau requests with the corrected timings. Dedicated metadata connections disable JIT, request custom plans, discourage sequential scans and retain a prepared statement per connection. The sequential-scan setting is a planner preference, not an index hint. Pattern geometry is serialized once per selected pattern rather than once per trip.
These settings do not affect other database clients. Compare production
plans and query timings before and after deploying; these changes do not
establish the cause of a particular production stall.

## Isolated SQL regression tests

The test script runs the actual SQL extracted from the Rust source in PGlite's
PostgreSQL engine. It needs no production database. It creates minimal fixtures
and stubs `ST_AsGeoJSON`; it does not validate PostGIS geometry behavior.

```sh
npm install --prefix /tmp/edelweiss-test @electric-sql/pglite@0.5.15
PGLITE_MODULE=/tmp/edelweiss-test/node_modules/@electric-sql/pglite/dist/index.js \
  node tools/test_edelweiss_metadata.mjs
cargo test --bin edelweiss
```

Cases cover import rotation, incomplete imports, duplicate GTFS IDs in different
feeds/chateaux, changed feed identity, missing-trip route fallback, missing public
route ID, exact pattern/shape/agency provenance, direction shape fallback,
non-detailed serialization bypass and distinct compiled response identities.
The plan check adds 30,000 unrelated rows to each large fixture table, runs
ANALYZE and uses EXPLAIN (ANALYZE, BUFFERS) with normal planner settings.
It checks executed index probes and that the unused storage branch has zero
actual loops. It is not a production query-plan benchmark.

## Stop timezones

The shared MOTIS plan builder used by HTTP and WebSocket responses includes
`timezone` on every leg's `from` and `to`, every `intermediateStops` entry,
and the plan's coordinate endpoints. It is an IANA identifier such as
`America/Los_Angeles`, or null when no zone can be resolved.

The timezone is resolved from the location coordinates with the existing
`tzf-rs` boundary database, initialized once per process. This works with
existing compiled timetables without PostgreSQL metadata or a timetable rebuild.
It represents civil time at the stop rather than the GTFS service timezone used
to interpret schedule offsets. All event timestamps remain UTC instants.

Clients should format boarding, alighting, and intermediate events using that
stop's timezone at the event instant (including daylight saving). Journey summary
start and end clocks use the first boarding and last alighting stop zones,
respectively, even when access/egress legs are present. Direct street journeys
use their coordinate endpoint zones.
