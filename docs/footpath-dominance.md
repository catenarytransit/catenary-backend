# FILTRA and flexible intermediate walking speeds

This PR keeps standalone FILTRA only. It does not rewrite the timetable,
remove routes, or build occurrence coverage, route-position indexes,
calendar masks, legacy certificates, or hybrid adjacency.

## Transfer costs

Edelweiss accepts the existing pedestrianSpeed range of 0.3–10 m/s.
Intermediate walking uses the request's integer-mm/s speed with
ceil(nominal_seconds * 1200 / speed_mm_s). GTFS and station transfer
minimums and prohibited transfers stay unchanged. Reconstruction and
the unpruned fallback use the same request-local speed. The candidate
footpath graph is unchanged: this rescales existing nominal OSR durations,
not an expanded graph for faster walkers.

## Offline certificates

Gentian supports repeatable exact speeds and inclusive speed intervals:

```sh
gentian --precompute-filtra compiled/routing/switzerland.bin \
  --filtra-speed-interval-mm-s 500:1000 \
  --filtra-speed-interval-mm-s 1000:1400 \
  --filtra-speed-interval-mm-s 1400:2000
```

Set GENTIAN_FILTRA_INTERVALS_MM_S=500:1000,1000:1400,1400:2000
for recurring builds. The singleton option --filtra-speed-mm-s remains
available as an exact-speed control (GENTIAN_FILTRA_SPEEDS_MM_S).
Each range is compiled sequentially; no online witness construction.
Default UTC window is yesterday through three days after today's midnight,
clamped to the timetable. Explicit --filtra-from-unix and --filtra-to-unix
must be supplied together. The maximum certificate window is 14 days.

A singleton runs the previous exact two-round FILTRA search. For a wider
interval, first-trip arrivals are independent of speed. Run the slow-endpoint
search for feasible witness upper bounds, then consider candidates using
fast-endpoint lower bounds. Retain all potential earliest boarding edges
whose candidate can survive a strict one-trip and weak two-trip end-state
comparison. Consider every FIFO chain and stop occurrence, retain ties and
uncertain states, and use separate trip-arrival and transfer-ready bounds.
The intended invariant is a superset of the exact-speed mask at every
integer speed in the range, not a union of the two endpoint masks.
Synthetic tests compare against exact interior masks; the regional paired
benchmarks must establish Pareto parity and actual pruning usage. This is
experimental; it does not constitute a completeness proof of FILTRA.

V2 sidecars are bit-packed, atomically published, and bind the inclusive
speed bounds, half-open UTC window, original graph fingerprint, edge count,
statistics and checksum. V1 experimental files are not loaded; regenerate
them. The original graph remains available for reconstruction and fallback.

## Edelweiss

Edelweiss discovers the V2 sidecars next to the regional timetable at
startup. Set EDELWEISS_FILTRA_MAX_VIEWS (default 3, maximum 16), or
EDELWEISS_ENABLE_FILTRA=0 to disable pruning. The adjacency is shared by
all integer speed keys in the certified range, but relaxation always uses
the actual requested speed. If ranges overlap, use the smallest retained
adjacency whose time window covers the point search. Missing/invalid
sidecars, uncovered speeds/windows, restricted modes and realtime snapshots
fall back to the full graph at the actual speed. No speed snapping.

## Benchmarks

Swiss and SoCal workflows compare only the unpruned same-binary baseline
and standalone FILTRA. Exact-speed controls and interval profiles run
separately. Each interval profile builds only one sidecar, then queries
interior and boundary speeds (including 0.73, 0.91, 1.19, 1.37, 1.63 and
1.81 m/s) and outside-range fallback controls. Report Pareto parity,
query-only speedups, retained edges, preprocessing, adjacency bytes and
coverage/fallback counters. A pass requires actual FILTRA point usage
for certified speeds and full-graph fallback for uncovered speeds.
Both directions and the prior Swiss regressions are retained.
