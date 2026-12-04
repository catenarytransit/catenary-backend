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
are unchanged. Witnesses are retained, never recursively suppressed.

This is a conservative sufficient condition, not FILTRA; no downstream
replacement, cross-route witness or egress-closure assumption. Both search
directions use the same retained graph. Full graph remains for reconstruction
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
