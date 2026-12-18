# Gentian calendar compression

Gentian V7 conservatively coalesces exact matching schedule variants within the
existing memory-bounded external assembly batch and FIFO chain. A group matches
source/import attempt, public route, ordered stops, exact used stop-event profile,
UTC departure time, route type, GTFS timezone, original GTFS departure time and
original stop_sequence numbers. The member UTC operating-day sets must be
pairwise disjoint; overlapping simultaneous services remain independent. No
cross-source or approximate-time merging is done. Batch boundaries can limit
compression but cannot lose service.

The transport's calendar is the union of member calendars. Every original trip
ID and trip-to-transport range remains present. A sparse V7 column stores the
original calendar for each association in a merged group. Edelweiss resolves
the raw source-scoped trip ID using the selected UTC departure day, while the
Aspen realtime resolver verifies the original association calendar before
accepting a scheduled update (so a cancellation cannot affect another trip's
operating day). Sidecar version 3 stores sparse original service-ID overrides;
the matching original GTFS departure time, timezone and stop_sequence dictionary
are shared. Realtime replacement keys remain (transport, UTC day).

A bounded source-local calendar-anchor cache shares immutable UTC anchors for
(service_id, timezone) across trips, with a fixed timetable epoch/horizon and
feed ownership. It clears after 4096 entries. Long FIFO transport chains also
intern identical active-column masks across days and reference them by a u16
row index. The companion routing-index layout is unchanged: these masks are
lazily generated in process.

**Deployment:** timetable V7 and realtime identity sidecar V3 are incompatible
with old binaries/files. Recompile the region timetables using the new Gentian
and deploy matching Edelweiss and companions together; do not replace individual
files from a different generation.

## Benchmark

The Gentian calendar compression A/B workflow pins the pre-change main revision,
imports a single Swiss GTFS/OSM snapshot, compiles both independent builds on the
same runner and horizon, and reports wall time, peak RSS, timetable/index/identity
bytes, transports, unique bitmaps and active instances. It checks a sorted hash
of every source-scoped original trip/range, route, exact schedule, stops and
original date bitmap. It then repeats 100 paired station-to-station searches
in ABBA order, requiring matching exact departure/arrival/boarding frontiers and
reporting median/p95 query latency and process peak RSS. No unmeasured performance
threshold is assumed.
