# Edelweiss streaming and stateless timetable pages

`POST /v1/route` and `GET /v1/route/ws` share request validation, OSR access/egress,
PONG, itinerary IDs, metadata/geometry rendering, and page cursor construction.
The existing HTTP endpoint returns one final MOTIS-shaped response. The socket
sends replacement snapshots while PONG continues working within the budget.
No client changes are included in this backend PR.

## Requests and IDs

The socket accepts JSON text frames (maximum 64 KiB):

```json
{
  "type": "route",
  "requestId": "trip-1-page-1",
  "query": {
    "from": {"lat": 33.6405, "lon": -117.8443},
    "to": {"lat": 34.0537, "lon": -118.2428},
    "departure_unix_seconds": 1794250800,
    "number_of_results_before": 2,
    "number_of_results_after": 8,
    "timeout_seconds": 5,
    "timetable_view": true
  }
}
```

`query` is the same object accepted by HTTP. Both transports accept these
additional fields (`requestId`, `numberOfResultsBefore`, `numberOfResultsAfter`,
and `pageCursor` are aliases for the snake_case names):

| Field | Meaning |
| --- | --- |
| `request_id` | Optional HTTP correlation ID, 1–128 bytes. Otherwise a deterministic SHA-256 ID of the parsed request is returned. For WS, omit it or match the required envelope `requestId`. |
| `number_of_results_before` | 0–16 transit connections arriving before the departure reference, or at/before an arrival reference. |
| `number_of_results_after` | 0–16 transit connections departing at/after the reference. |
| `page_cursor` | Opaque `previousPageCursor` or `nextPageCursor` from a preceding response; resend the complete original query. |

When either count is supplied, the omitted count is zero and at least one must
be positive. Counts are page sizes: all alternatives tied at the boundary second
are included, so a page can be larger. Direct walking is separate and does not
consume a transit connection slot. A budget, timetable boundary, or absence of
service can produce fewer connections. Counts use independent arrival/departure
searches, rather than filtering departures from a single arrive-by result set.

Without counts/cursors, HTTP retains its existing interval/minimum behavior.
WS defaults to a page of 16 in the requested direction (or `min_itineraries` if
supplied). Streaming and pagination require `timetable_view=true`.

The server echoes `requestId` on every WS event and HTTP success/error response.
A socket remembers at most 128 ID/fingerprint pairs, but no completed journeys
or search arrays. Repeating the same active ID and JSON query is acknowledged
without starting another worker. Reusing an ID for different query JSON is an
error; assign a new ID to every page. A completed identical request can be
recomputed. Reconnect after 128 distinct IDs. There is no global response cache.

## Events and rendering

```json
{"type":"accepted","requestId":"trip-1-page-1","duplicate":false}
{"type":"snapshot","requestId":"trip-1-page-1","sequence":1,"response":{"itineraries":[],"direct":[]}}
{"type":"complete","requestId":"trip-1-page-1","response":{"itineraries":[],"direct":[]}}
```

The empty arrays above abbreviate real MOTIS-shaped responses. Each journey has
a deterministic nonempty `id`. Snapshots contain the current page, **not deltas**:
replace the previous snapshot for that request ID. This also handles a journey
removed by dominance or changed by final transfer refinement. `complete` contains
the authoritative final snapshot, even when its IDs did not change.

Store snapshots separately by page request ID, then deduplicate by itinerary ID
when merging pages into the UI. Ignore events belonging to an abandoned request.

Only reconstructed, cursor-validated journeys are published, after a completed
PING/PONG sweep. A raw PING candidate is never sent. The first snapshot can
contain one or several connections. It is not guaranteed within a fixed number
of milliseconds: the first sweep and presentation enrichment must finish first.
Very short or heavily contended searches may send only the authoritative `complete`.

Count-based streaming and HTTP searches stop at the first completed PONG
sweep that fulfills the requested transit page size (including all boundary
ties), or earlier at the wall budget, an empty PING, the timetable edge, or
Nigiri's six-day cursor cap. Unreconstructed, rejected and direct-only
candidates do not fill transit page slots. Both directions retain independent
counts; the first full side does not cancel the second. The budget starts after OSR
access/egress preparation and includes the lightweight snapshot handoff, not
presentation SQL, rendering, socket delivery or final enrichment. With both directions,
the first side receives half the remaining time; the other receives the remainder.
The requested timestamp direction is searched first. This is a cooperative soft
budget, checked at complete sweep boundaries, so a sweep can overrun it.
`debugOutput.raptor.profile_budget_exhausted` and per-side `debugOutput.pages`
distinguish partial searches from natural completion. `complete` means the worker
finished, not that every timetable connection was enumerated.

Only new/changed provisional itinerary IDs are rendered during search. Snapshots
fetch actual presentation metadata before publication: route names, route and
fallback colours, headsigns and agencies are present when available in GTFS.
They carry `enrichmentPending: true` because GTFS instance/stop-sequence
reconstruction and detailed geometry are deferred. Clients must replace the
snapshot with the authoritative `complete` response even if IDs are unchanged
(`enrichmentPending: false`). The per-snapshot
`debugOutput.snapshotMetadataMs` includes metadata lookup for new journeys.
RAPTOR hands off reconstructed pages and statistics to a separate process-wide
four-thread rendering pool. Per request, one render may be in flight and only
the newest pending replacement page is retained. Slow SQL or client delivery
can delay or coalesce provisional frames but never blocks the search callback.
A failed provisional render stops further provisional enrichment for the request;
the final render still attempts the authoritative response. When routing ends,
obsolete queued work is discarded and any in-flight work is joined before the
final response, so snapshots cannot arrive after `complete`. Cancellation is
checked before and after rendering; an already-running SQL call is not
forcibly interrupted. The socket handles delivery/heartbeats on the async
runtime, and its two-message channel backpressures the renderer only.

Final `debugOutput` includes `snapshotCoalesced`,
`snapshotDiscardedAtFinish`, and `snapshotWorkerFailed`.
`timings.raptor_ms` measures search wall time before the join,
`snapshot_drain_ms` measures the post-search join, and `response_build_ms`
and `metadata_ms` accumulate render work including overlapping provisional
work. These phase durations must not be added to calculate request wall time.

## Scroll later and request earlier

Keep the original locations/modes/options, give the next request a new ID, and
set its `page_cursor` to the returned cursor:

```js
function nextPage(originalQuery, response, earlier, requestId) {
  const cursor = earlier ? response.previousPageCursor : response.nextPageCursor;
  if (!cursor) return; // no transit boundary was established
  socket.send(JSON.stringify({
    type: "route", requestId,
    query: {
      ...originalQuery,
      request_id: requestId,
      page_cursor: cursor,
      number_of_results_before: earlier ? 6 : 0,
      number_of_results_after: earlier ? 0 : 6
    }
  }));
}
```

A previous cursor anchors an arrive-by search one second before the earliest
returned transit arrival. A next cursor anchors a departure search one second
after the latest returned transit departure. Whole-second ties remain together.
This follows the before/after model described in
[OJP TripRequest 2.0](https://opentransportdata.swiss/en/cookbook/open-journey-planner-ojp-landing-page/ojptriprequest-2-0/),
using Edelweiss's second precision instead of OJP's one-minute example offsets.
Page searches use a one-second initial PONG interval and then expand by connection
count. Changing page size is allowed. Changing other query options invalidates the
cursor. Cursors contain versioned query/time/direction data, not server references;
they are query-bound descriptors, not authenticated tokens or frozen timetable
snapshots. Reconnection, another worker, and another server can serve a page.

Each page recomputes access/egress and allocates its own RAPTOR buffers. They are
dropped when the request finishes/cancels, even if the socket remains open. Shared
read-only timetable/OSR data remains loaded as before. Clients may use HTTP for
any page with the same query and cursor fields.

## Replacing and cancelling requests

Without negotiating a WebSocket subprotocol, a different ID received while a request runs cancels that search and queues one
replacement. Events are `queued` for the new ID, `cancelled` for the old ID, then
`accepted` and snapshots for the new one. A second queued replacement is rejected
until the first starts or is cancelled. This bounds active RAPTOR state to one
worker per socket. Explicit cancellation is:

```json
{"type":"cancel","requestId":"trip-1-page-1"}
```

An active request responds with `cancelling`, then `cancelled` after its blocking
worker exits. A queued request can be cancelled immediately. A disconnect also
sets the cancellation flag. Cancellation is cooperative between point searches
and sweeps; an in-flight OSR call or point search finishes before resources are
released. No further snapshots from the cancelled request are forwarded.

Errors use `{"type":"error","requestId":"...","message":"..."}`. Malformed
commands without a usable ID return a null ID. The server pings every 15 seconds
and closes connections without heartbeat activity for 45 seconds. Reverse proxies
must forward WebSocket upgrades to `/v1/route/ws`.

## Opt-in concurrent requests (v1 and v2)

Offer the WebSocket subprotocol `edelweiss.multiplex.v1` and check that the
upgrade response actually selects it. Servers that do not select it retain
the original replacement semantics. Do not send multiplex-only fields to
an older server. Existing clients need no changes.

On a negotiated connection, different request IDs run independently. Each
has its own sequence, snapshots, completion and explicit cancellation. The
connection admits at most three active workers (including workers draining
after cancellation), with up to three queued requests. A queued request is
accepted only when a slot becomes available. An active duplicate is
acknowledged and does not restart work; queued IDs also reserve their
fingerprint. Requests beyond the queue limit receive a request-specific error.
Opted-in sockets share a process-wide admission semaphore (default eight,
configurable with `EDELWEISS_WS_MULTIPLEX_WORKERS` in 1..1024; invalid
values use eight). Admission waits asynchronously for at most ten seconds,
then sends a retryable request error. Legacy WebSocket and HTTP admission
limits are unchanged. A permit is held until the blocking worker exits.

For a fresh origin/destination/time/options search, send the same route
envelope with `"replaceAll":true`. This cancels all existing requests on
that socket and discards all queued requests, retaining only the latest
replacement if all three workers are still draining. The new search can
start as soon as any slot is available. Page requests omit replaceAll so
earlier and later searches can overlap with the initial search. Clients
must stop issuing old-generation pages, discard stale request IDs and
cancel obsolete local jobs when starting a new generation. Sending cancel
for an individual ID does not interrupt other active requests. Closing the
connection cancels every worker. No cancellation frees a slot until the
worker has returned; an in-progress OSR or point search is cooperative.

```json
{"type":"route","requestId":"new-search","replaceAll":true,"query":{"from":{"lat":33.6405,"lon":-117.8443},"to":{"lat":34.0537,"lon":-118.2428},"departure_unix_seconds":1794250800,"number_of_results_after":8,"timetable_view":true}}
```

## Verification

```sh
cargo test --locked --manifest-path tools/raptor-check/Cargo.toml
cargo test --locked --manifest-path tools/edelweiss-stream-check/Cargo.toml
cargo check --bin edelweiss
```

The first harness compiles the production routing modules and exercises real
PONG frontiers, streaming, cancellation, deadlines, and the existing routing
regressions. The second compiles the production pagination/socket modules and
uses real TCP WebSockets with a controlled worker to test delivery before
completion, IDs, cancellation, replacement ordering, disconnect cleanup, and page
boundaries. It does not substitute for running the full binary against production
OSR graphs and PostgreSQL metadata.
