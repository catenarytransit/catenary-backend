# Gentian disk-backed footpath compilation (first memory-reduction phase)

## Changes

- Direct OSR routing writes completed source rows to a private disk-backed CSR scratch file rather than retaining a regional \`Vec<Vec<(u32, u32)>>\`.
- The directed, duration-bounded closure reads the immutable raw CSR from a read-only mapping and spills each completed row immediately into a second scratch file.
- Closure reuses the per-source Dijkstra hash table, heap and output row capacity.
- Final incoming footpaths use degree counting, prefix sums and exact-sized storage, not a temporary \`Vec<Vec<Edge>>\`.
- Raw transfer scratch data is explicitly destroyed before writing final incoming/outgoing columns.
- Scratch files are removed through RAII on normal exit and error unwinding. The scratch directory is the existing \`--scratch-dir\`, defaulting to the timetable output directory.

## Current bounds and known limitations

Peak **intermediate graph storage** is no longer proportional to every raw or closed directed edge. The CSR offset table remains an O(number of stops) heap allocation, and the current-origin native OSR routing search and closure frontier remain heap resident.

This patch deliberately retains **final \`TimetableOwned.footpaths_in/out\` arrays**, complete region-wide native OSR match stores and the assembled schedule columns in memory. It therefore **does not establish a hard process-wide RSS limit**. Next stages should introduce external final-column publication and bounded native match caching.

The scratch files consume disk space and mmap pages may contribute to RSS/cgroup usage. Use a disk-backed scratch path, not a tmpfs mount.

## Correctness

- Preserve existing directed transfers, exact-second durations, and OSR-verified adjacency.
- Preserve minimum-duration deduplication per destination, as well as duration-first ordering.
- Preserve transit-footpath closure within the existing maximum-duration bound.
- Build incoming adjacency by externally sorting exactly the same closed outgoing edges, without quantizing durations.
- Keep the existing published timetable schema and Edelweiss reader unchanged.

## Verification

New tests exercise disk scratch round trips, empty graph, invalid rows, directed closure, maximum-duration cutoff, incoming external sort, and outgoing/incoming CSR ordering. An integration test publishes a timetable using both external columns and verifies exact contents through the strict mapped reader.

This PR was authored through the GitHub connector. A Rust toolchain and network-enabled checkout are not available in the execution environment, so **Cargo compilation and a full region build have not been executed**. Run:

\`\`\`bash
cargo test --bin gentian
cargo test --lib routing_common::timetable
cargo build --release --bin gentian
\`\`\`

On the failing large region, compare \`/usr/bin/time -v\` peak RSS, \`/sys/fs/cgroup/memory.peak\`, \`memory.events\`, stage logging, and canonical directed edge triples against the current main build. If the old build fails before producing edges, use a smaller representative region for full parity and run the large region for a peak-memory comparison.
