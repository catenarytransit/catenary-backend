# Swiss RAPTOR kernel optimization experiment

The baseline is the production merge of #340, 6a220fe1bef1013f32b861bc108b039f4cbc0d5a. The same Gentian v6 timetable and existing mmap sidecar are used for both binaries. No file-format change. The production scalar PING/PONG kernel remains exact-second.

Changes:
- Sparse two-level bitmaps for round, temporary and best-label state; dense fallback when marks are numerous. Direction changes still refresh sentinels densely.
- Radix queue for integer lower-bound Dijkstra, preserving exact seconds.
- Shared stop-occurrence CSR with directional first boarding position. Full downstream suffix remains available.
- Lazy per-start-day active-column masks for long FIFO chains; word skipping, original realtime suppression, same event precision. Additional RAM is proportional to calendar days times long-chain columns / 8, and is not persisted.
- Single-pattern event lookup and cached slices into the existing mapped index.
- Compile-time direction, realtime and PING-bound dispatch for static scans.
- Reuse PING bound rows; share the arrival worklist across transfer phases; reject non-improving raw walk bounds before transfer-rule lookup.
- Greedy work-weighted static route scheduling.

The Swiss workflow runs the production kernel from tools/raptor-check directly rather than HTTP/OSR endpoint discovery. It uses full Swiss GTFS and OSM-derived intermediate footpaths, with the existing 500 m bus cap and directional pruning in both variants. This isolates algorithm runtime from access/egress computation and JSON response hydration. No live RT feed or arbitrary walking-speed comparison is implied. The benchmark logs query duration, exact departure/arrival/boarding frontier, counters, distance bands, peak RSS (process logs), shared fixture hashes and revision IDs. Two runs per variant in ABBA order. It fails on a timeout, different frontier, missing results, geometric speedup below 1.05x or p95 regression above 5%.

Deferred: direct realtime run-index redesign, event-indexed recursive reconstruction, sparse direction flips, and persistent calendar masks in a new sidecar schema. These require separate correctness/memory experiments. Existing runtime graph and transfer semantics are unchanged.
