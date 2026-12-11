# Edelweiss response metadata

`debugOutput.timings.metadata_ms` measures metadata key collection, worker queueing,
connection establishment, PostgreSQL queries and row/shape decoding. Previously it
also included OSR street geometry reconstruction and JSON assembly. The new
`response_build_ms` measures that entire response-building phase, **including**
metadata; do not add it to `metadata_ms` when calculating totals.

Only trips present in returned journeys are queried. Keys are deduplicated with
the compiled feed/attempt/trip identity, then grouped by chateau. One batch runs
per chateau on a dedicated four-thread Rayon pool shared by all HTTP requests.
At most four metadata database operations run simultaneously in this process. Every request queries PostgreSQL; no cross-request metadata result cache is used. Each batch deduplicates trip, route, agency, itinerary pattern and shape IDs before direct table reads.
Each of the four workers reuses its PostgreSQL connection, discarding it on
query error. Slow successful batches log queue, connection, query and decoding
milliseconds separately. SQL errors retain the chateau context and fail the
request as before.

## Raw metadata stages

All presentation data (trips, routes, agencies, itinerary metadata, direction
metadata and shapes) uses physical tables and chateau + public ID. The compiled
feed/attempt is only a response correlation key. Public ID collisions inside
one chateau have unspecified LIMIT 1 selection, including shapes/patterns;
this is intentionally not a production-attempt ranking policy.

The physical Maple v2 timing tables have no chateau column. The timing-only
stage uses the selected trip row's physical feed/attempt/pattern key, never
the compiled attempt, and retains the mutually exclusive legacy fallback.
Removing those physical keys would mix stop sequences between imports and
could corrupt realtime boarding sequences and service-date reconstruction.

First WebSocket snapshots hydrate route names, colours, agencies, headsigns
and other presentation fields on a separate bounded rendering pool, concurrently
with RAPTOR. Search hands off reconstructed pages without waiting for SQL.
Full stop-sequence/timing reconstruction and detailed geometry are deferred
until the final response. Only the latest pending replacement page is retained.
Existing request-local rendered-journey reuse remains; no persistent metadata
cache is added.

Independent prepared SELECTs read each raw presentation table using
`chateau = $1 AND public_id = ANY($2)` and narrow projections. Rust joins only
the returned rows in request-local maps. Direction and shape queries are
skipped if both route colours are valid and detailed geometry is not requested.
When fallback colours are needed, the shape colour query does not select
geometry. The full response retains the physical timing and deduplicated
geometry queries from the previous implementation. All stages use a shared
read-only repeatable-read snapshot.

The first populated snapshot still waits for presentation metadata, but the
search does not. Disk contention can delay snapshot delivery and the final
join, not consume the search budget through synchronous SQL. The four existing
database workers still bound database concurrency. The isolated SQL benchmark
does not measure overlapping search/render behavior; there is no hard production
latency guarantee.

The dedicated connections reuse prepared generic plans to avoid repeating
planning for every batch; no metadata result cache. Normal planner cost
settings are retained. Slow logs split public, timing and shape milliseconds.
All public-ID probes reuse existing indexes, including `direction_pattern_meta_chateau_and_id` from the 2024-06-08-072911 interpolated-trips migration. No schema or index migration is required.

## Validation and Swiss A/B

The Swiss metadata workflow imports the real `f-u0-switzerland` feed once via
Maple. Both implementations read the same analyzed database and exact trip
batches; the harness compiles the production metadata fetch and decoding
functions from each revision with identical dependencies. It alternates order,
measures only metadata (including database round trips and Rust decoding),
checks every field of every result and reports p50, p95 and paired geometric
speedup. It is not an HTTP/RAPTOR benchmark; worker contention and production
disk latency are not reproduced. The first-presentation A/B compares main's existing non-detailed hydration
(main actually sends blank provisional metadata) with the candidate's actual
presentation-only function. Both variants' full-response metadata is also
compared. Gates: first-presentation p95 strictly below 1 ms and geometric
speedup at least 1.25x; full non-detailed p95 below 1 ms; no >5% full p95
regression; exact full and presentation parity and nonzero colour coverage.
Detailed geometry is reported separately and is not subject to the absolute
1 ms gate. These are warm-connection, local database measurements, not a
production guarantee. No speedup is assumed until CI passes.

The standalone PostgreSQL fixture test checks public keys, missing trips,
physical timing fallback, and geometry deduplication. See
`tools/test_edelweiss_metadata.mjs` for the command.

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
