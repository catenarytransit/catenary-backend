# Reusing Gentian footpaths during timetable replacement

```sh
cargo run --release --bin gentian -- \
  --build --region europe --osr-dir /path/to/europe-osr \
  --reuse-footpaths
```

Include the same transfer options as the existing full build (in particular `--max-bus-transfer-meters` and `--prune-redundant-bus-footpaths` if used).
The output is still the standard V6 timetable and its three Edelweiss sidecars.

Every build compiles the latest eligible GTFS sources, stop patterns, trips, service calendars and UTC traffic masks, including the newly requested `--first-utc-day` / `--day-count` horizon. Trip identities, platform metadata and the precompiled routing index are produced fresh. No old transit schedule columns are copied.

A successful full build now includes a private `*.footpath-cache.bin` manifest in its atomically published generation directory. The optional `--reuse-footpaths` flag checks the previous generation for that manifest. The first run against an older binary without a manifest must do a full build; later runs can reuse the complete directed transfer graph and OSR matching columns.

A missing file, changed OSR graph, changed stop geometry/platform hints, changed transfer settings, or changed pruning inputs is a logged cache miss and triggers the normal full transfer build. The existing generation remains published until the new one is complete.

The stop mapping is a checked bijection on (chateau, feed, stop ID), independent of an updated import attempt. Multiple active attempts with the same stop ID require an exact attempt match; ambiguities or added/removed stops cause a miss.

Both origin and target indexes, OSR candidate rows and platform matches are remapped. Incoming/outgoing rows are sorted by duration and new target, streamed to disk and published with the usual strict reader. The cache fingerprint also includes the effective bus-mode cap, explicit exemptions, directional coverage and aliases; role renumbering can conservatively cause a miss. This is not yet incremental computation for additions/deletions or a raw OSR cache for changed pruning policies.

The manifest is not a runtime dependency and must stay with the immutable generation. Do not edit or copy it separately. Bump the cache version when OSR matching, pedestrian routing, pruning or closure semantics change.

```sh
cargo test --bin gentian footpath_reuse
cargo test --bin gentian reuse_footpaths_is_opt_in_for_builds
```

On production-sized data, compare a cache hit against a full rebuild with the same current inputs: canonical directed edge sets keyed by GTFS stop identity, OSR row contents, source/trip IDs, calendar masks and representative routing queries. Measure elapsed times and peak RSS separately. No region benchmark is included in this change.
