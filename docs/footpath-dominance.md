# Experimental same-trip footpath dominance certificates

Enable with EDELWEISS_FOOTPATH_DOMINANCE=1. Default off. The original
timetable and routing-index files are unchanged; certificates and filtered
forward/reverse CSR views are built lazily once per loaded TransportIndex.
All realtime-snapshot queries use the full graph. This deliberately avoids
assuming a uniform delay or stable route coverage for added/detoured trips.

For S→B to be suppressed, a single retained S→A must cover every boardable
occurrence at B (including repeated stop visits and all route variants).
A must precede B on that same route, permit pickup, and preserve wheelchair
pickup permission. For every timing profile on that route, we require
departure(B)-departure(A) <= effective_walk(S,B)-effective_walk(S,A).
Effective costs include station and pair-specific GTFS transfer minima and
prohibitions. Because the same vehicle is boarded upstream, its downstream
alighting times, permissions, destinations and further transfer opportunities
are unchanged. Witnesses are retained, never recursively suppressed. A certificate is only a candidate: the bounded forward PONG scan rechecks all occurrences against actual marked ready labels. PING, reverse searches, and endpoint labels retain the base graph. Hybrid uses FILTRA as the base graph and guards additional same-vehicle removals.

This is a conservative sufficient condition, not FILTRA; no downstream
replacement, cross-route witness or egress-closure assumption. The reverse
adjacency is not used to suppress ready labels. Full graph remains for reconstruction
and admissible lower bounds. Runtime enablement is static-only; do not enable
in production until PING/PONG Pareto parity is validated.

The existing engine uses stored intermediate walk seconds; custom pedestrian
speed currently affects OSR access/egress only. Certificates validate exact
effective durations, not a speed bucket. If intermediate per-request speeds
are introduced, build/select a view validated at those costs (and adapt
early pruning and lower bounds); never reuse a view at a different speed.
No quantisation or intermediate-speed routing change is made here.

The A/B uses the same binary and immutable inputs, flag off (main-equivalent)
versus on. Both Swiss and SoCal run one persistent benchmark-only Edelweiss
JSONL worker per variant. The dominance worker eagerly initializes the exact
static certificate cache before the readiness handshake; both workers warm up
each request once, then alternate A/B order across measured repetitions.
RAPTOR, walking and end-to-end query timings exclude certificate construction
and process startup. Startup wall time, per-region preprocessing time and
certificate counts are recorded separately in startup-and-preprocessing.json;
request wall time includes JSONL IPC but not startup. Any lazy construction
during a measured request fails the benchmark. Exact returned
(startTime,endTime,transfers) sets and query budget completion remain hard gates;
timings are observations, not a required speedup.


## Query-time pruning matrix

The JSONL benchmark accepts **benchmarkPruningVariant** and
**benchmarkTransferSpeed** (m/s, 0.5–2.0) per request. All variants, including
main, use the same intermediate transfer duration model. This is an
experimental scaling of stored nominal OSR seconds (1.2 m/s reference),
rounded up to integer seconds; fixed station/GTFS minimum times and
prohibitions remain in force. It does not infer path distances or invent
transfers outside Gentian's existing candidate graph. The production HTTP
request semantics remain unchanged. Lower bounds are conservatively weakened
for faster speeds. The same model is used in PONG, reconstruction and
validation. The original fixed-speed PR variant (legacy) is measured only at
1.2 m/s.

- single: same retained, actually marked ready stop covers every boarding
  occurrence, using speed-independent maximum adjacent event-gap prefix sums.
- multi: different retained ready stops can witness different occurrences.
- window: checks actual earliest/latest eligible vehicle in each FIFO chain,
  including service day and repeated stop occurrence.
- blocks: groups of 16 duration-sorted edges, skip when the admissible
  block lower bound is strictly outside the destination bound.
- route-range: skips impossible scan prefix and suffix per FIFO chain.
- calendar: jumps directly to the next active event day using calendar words;
  retains exact per-transport calendar and realtime suppression checks.
- ultra-inspired: query-local two-ride witness; the previous boarding round
  already reaches each alighting state of a candidate next trip.
- filtra-inspired: same candidate search, plus distinct earlier ready-state
  and destination-egress witnesses, inspired by PR #324. No assumption of
  egress closure. Both are bounded conservative subsets of the corresponding
  shortcut algorithms, not implementations of their complete preprocessing.
- combined: multi + blocks + route-range + calendar. Event-specific witness
  scans remain separately measured to avoid stacking costly checks by default.

The schedule-dependent dynamic rules only prune during PONG and only in the
absence of a realtime snapshot. They use actual marked replacement labels,
not a chain of mutually suppressed edges. Realtime queries retain all edges;
route range, calendar and bound checks use the pinned graph and exact
suppression checks. Extending witness checks to realtime requires actual
run identities, stop occurrences, and updated departure/arrival times
from the pinned snapshot. The benchmark is static-only; parity is not a proof.

Both workflows run seven speed jobs by default (0.5/0.8/1.0/1.2/1.5/1.8/2.0),
60 random pairs and the fixed cases. Fixed cases test both directions;
random directions alternate by ID. Each job compiles once and uses one
persistent router across all variants. SoCal input hashes may differ between
speed jobs because the source feed is live; paired comparisons within a job
share the exact same data. Swiss jobs select a single unexpired
swiss-inputs artifact from the HypRAPTOR workflow, verify all five source
hashes and use that same GTFS and checked PBF. If the artifact has expired,
rerun HypRAPTOR's preparation; there is no silent fresh-extract fallback.
Reports list all timetable and sidecar file sizes in bytes and MiB, estimate
the in-memory gap index, separate preprocessing from timed queries, and retain
raw response/timing/diagnostic records and per-variant speedups. Parity and
budget exhaustion fail CI; incomplete/mismatching pairs are excluded from
speedup calculations. Production flag remains opt-in.

## Preprocessing experiment v2

Seven new variants use exact integer speed keys. The original graph is never rewritten. Same-vehicle occurrence coverage is precomputed across all timing profiles, then customized outside measured queries. FILTRA uses the original PR #324 two-round search in strict egress mode with explicit speed passed to every worker. Its finite time window is checked per point search; any unsupported window or filtered modes falls back. Hybrid applies multi-witness proofs only to surviving FILTRA edges, not an independent mask intersection. All schedule-dependent views fail open with realtime. Route positions include repeated occurrences; exact service-day column masks preserve realtime suppression. The benchmark uses 1000 random station pairs per speed in both regions and seeded shuffled execution order. FILTRA coverage defaults to one day before and two days after the requested day; benchmark journeys are capped at 12 hours and initial search window is one hour. Point searches outside the prepared window fall back, counted separately. The exact speed certificates do not interpolate FILTRA decisions across speeds. Preparation time and memory are reported separately from query timing.

## Persisted FILTRA (v1)

Gentian can publish a bit-packed FILTRA mask for each exact integer speed and UTC interval, either as part of the normal build (add the three FILTRA options) or against an existing timetable:

```sh
gentian --precompute-filtra compiled/routing/switzerland.bin \\
  --filtra-speed-mm-s 1200 --filtra-from-unix 1796428800 --filtra-to-unix 1796688000
```

Repeat the speed option for additional speed keys. The interval is clamped to the compiled service horizon and limited to fourteen days. A sidecar is written atomically next to the timetable; its name contains the speed and clamped window. The format includes the complete pinned timetable BLAKE3 fingerprint, exact speed and window, edge count, compiler statistics and checksum. Deploy the sidecar with its matching timetable. Edelweiss never performs the expensive two-round FILTRA search; a missing, invalid, or incompatible sidecar falls back to the base graph. The benchmark sets BENCH_REQUIRE_PERSISTED_FILTRA=1 to reject missing sidecars. Real-time/mode/window fallbacks still apply. Both benchmark runners build sidecars with Gentian before starting the query worker and report compiler time, sidecar bytes, loader time and materialization separately. These are exact-speed masks, not interpolated or parametric certificates. Bump the sidecar version when the FILTRA proof or transfer-cost model changes.


## Low-memory FILTRA and exact-cost interval experiment

The compiler canonicalizes the integer transfer-speed key to the lower endpoint of the maximal interval over which every stored raw walking duration rounds to the same number of seconds. The router recomputes this interval against the pinned timetable before loading the canonical v1 mask. This is a conservative exact-cost certificate, not interpolation or a proof across changed costs: for long or diverse footpaths the interval can be a singleton. The speed-interval bounds are reported in the benchmark. Existing exact-key artifacts remain compatible.

FILTRA already used Rayon; the dedicated `FILTRA_THREADS` pool now uses one scratch arena per worker and dynamically assigns batches of sixteen sources. Default is at most eight logical CPUs. CI uses four, reports compiler wall time, and keeps the bitwise union deterministic. No per-speed parallel nesting is needed.

`BENCH_FILTRA_ONLY=1` runs a fresh worker comparing main and persisted FILTRA without constructing the occurrence coverage, single/multi/hybrid adjacency or active-column masks. Both workflows include a separate 1.2 m/s low-memory job. The raw timetable, lower bounds, transfer semantics and fail-open guards remain unchanged. The benchmark reports route marking, route scan setup, route scan, merge and walking times separately; timing is per round, not per event. The full Swiss 1.2 m/s suite runs the two seeded regression cases before its remaining random cases, preserving the same sample identities and failing immediately if either differs.

## Production flexible transfer speeds and sidecar discovery

HTTP (including streaming and pagination) and normal CLI requests install the
request-local transfer duration scope. `pedestrianSpeed` retains the 0.3–10 m/s
API range, rounded to integer mm/s for intermediate walks. Nominal stored
seconds are scaled conservatively; fixed station/GTFS minima stay fixed.
This uses the existing candidate graph, not new edges beyond Gentian's
candidate horizon or unrounded OSR distances. FILTRA is independent of speed.

For recurring Gentian builds, set e.g. `GENTIAN_FILTRA_SPEEDS_MM_S=800,1200,1500`
or repeat `--filtra-speed-mm-s`. Without explicit UTC endpoints the window is
yesterday 00:00 UTC through three days after today's 00:00 UTC, clamped to
the compiled horizon. No configured speeds means no FILTRA work. Use the same
options with `--precompute-filtra`. Speeds are processed sequentially.

Edelweiss discovers sidecars adjacent to each timetable at startup, checks
fingerprint, checksum, exact speed and dates, and loads standalone adjacency
only. It defaults to three views per region, prioritizing speeds nearest
1.2 m/s; set `EDELWEISS_FILTRA_MAX_VIEWS=0..16` to change the cap or
`EDELWEISS_ENABLE_FILTRA=0` to disable pruning. One window per speed is loaded.
Unprepared speeds (including unmaterialized aliases), out-of-window searches,
restricted modes, realtime, and missing/invalid sidecars use the full graph
at the requested speed. Restart after deploying new sidecars. The cap is a
view count, not a byte budget; continental RSS and realtime parity need testing.

Both CI matrices include 0.73, 1.19 and 1.37 m/s. The parametric-filtra
variant uses the normal request path; the standalone job requires production
sidecar discovery to load its views before running paired parity checks.
