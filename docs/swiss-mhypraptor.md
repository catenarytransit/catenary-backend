# Swiss flat HypRAPTOR experiment

## Current implementation

The experiment uses **Mt-KaHyPar 1.7.1** to compute one flat eight-cell route partition. The default graph includes every usable directed footpath from the compiled timetable, represented by a zero-weight auxiliary vertex. The benchmark retains the existing branch, binary, Python helper and `MHYPRAPTOR_*` environment names for compatibility. It no longer uses the sequential `kahypar` package or its INI configuration.

The original timetable and routing index are shared with the pinned main executable. Preprocessing adds timetable-dependent fill-in metadata and a compressed binary. Full source and target cells use the original routes; inactive cells use their retained fill-in. This remains an experimental implementation: changing the partitioner does not establish Pareto parity or a speedup.

The design follows the route/footpath hypergraph in Delling et al., [*Faster Transit Routing by Hyper Partitioning*, ATMOS 2017](https://drops.dagstuhl.de/storage/01oasics/oasics-vol059_atmos2017/OASIcs.ATMOS.2017.8/OASIcs.ATMOS.2017.8.pdf), Sections 4.1–4.3. The current production input, partitioner, balance settings and bounded fill-in differ from the paper's experiment. The optional `paper-style` geometry is a control using current GTFS and OSR data, not a reproduction of the historical Swiss dataset.

## Full weighted hypergraph

| Component | Representation |
|---|---|
| Transit route | One vertex, weighted by stops multiplied by active service-day trip instances, with a unit floor for inactive routes. |
| Usable directed footpath | One additional vertex of weight **zero**, incident to the stop hyperedges at its endpoints. |
| Stop | A hyperedge containing all incident route and footpath vertices, weighted by `round(100 * ln(max(events, 2)))`; the floor handles stops with fewer than two events. |
| Parallel stop hyperedges | Merged by summing their weights. Empty and singleton edges cannot be cut and are omitted. |

Section 5, "Hypergraph Partitioning" (page 8:8), explicitly assigns constant weight 0 to transfer vertices. This is a partition balance weight, not the walking duration: actual transfer times and restrictions remain in the routing network.

Reciprocal footpaths remain separate vertices. The full graph also keeps footpaths between stops with identical route incidence, self transfers and usable footpaths at stops without transit routes. Transfers prohibited by the runtime transfer rules are excluded. Zero auxiliary weight prevents the number of footpaths from being mistaken for transit scan workload.

The exported graph includes ordered `footpath_vertices` endpoint pairs and a `stop_hyperedges` mapping, allowing each raw auxiliary assignment to be related back to its stops. The raw partition retains all vertex assignments; a separate route-only assignment is used by the router. Directed boundary discovery still checks the complete legal transfer graph, including any footpaths omitted by an explicitly selected distance ablation.

Mt-KaHyPar receives this weighted hypergraph directly through its native Python interface and minimizes the weighted **cut** objective. It does not partition a route-only surrogate. Three seeds, 42, 73 and 101, use the same preset and balance limit; diagnostics record the candidate metrics and selected candidate. Python is only required during preprocessing.

### Balance and preset settings

`MHYPRAPTOR_PARTITION_EPSILON` limits maximum cell weight relative to average cell weight. Its default `0.20` means a 20% allowance. It is neither a largest/smallest ratio nor a translation of h-metis's recursive `UBfactor`. See the [Mt-KaHyPar balance documentation](https://github.com/kahypar/mt-kahypar) and the [h-metis manual](https://papers.karypis.org/glaros/files/sw/hmetis/manual.pdf).

This is a controlled starting point, not a tuned optimum: tighter balance may split metropolitan route groups and increase the cut or fill-in. Measure that trade-off before changing the allowance; the paper's reported Swiss eight-cell balance ratio of 3.6 does not correspond to this strict configuration.

The preset is `deterministic`, with two worker threads by default. Other presets are deliberately unavailable here because the pinned upstream flow implementation has a positive vertex-weight assumption; accepting a tiny zero-weight graph in a release wheel is insufficient validation of that path. Changing auxiliary zero weights to positive values would change the balancing problem.

## Benchmark defaults and controls

| Setting | Default | Purpose |
|---|---|---|
| `BENCH_GEOMETRY` | `production` | 35-day timetable; OSR candidates within 1,200 m and transfers up to 900 s. |
| `MHYPRAPTOR_PARTITION_FACTORS` | `8` | One flat eight-cell partition. |
| `MHYPRAPTOR_PARTITION_THREADS` | `2` | Mt-KaHyPar worker threads. |
| `MHYPRAPTOR_PARTITION_PRESET` | `deterministic` | Preset without flow refinement. |
| `MHYPRAPTOR_PARTITION_EPSILON` | `0.20` | Maximum cell-weight allowance above the average. |
| `MHYPRAPTOR_PARTITION_FOOTPATH_METERS` | `all` | Include the full usable transfer graph in partitioning. |
| `MHYPRAPTOR_BACKBONE_KM` | `0` | Disable the separate always-full interregional backbone. |
| `MHYPRAPTOR_FOOTPATH_POLICY` | `off` | Avoid diagnostic per-footpath mask checks during the timing baseline. |
| `MHYPRAPTOR_FILL_BUDGET_SECONDS` | `0` | 0 disables the application-level deadline; GitHub hosted job limit remains six hours. |
| `MHYPRAPTOR_CELL_WORKERS` | `2` | Maximum concurrent cell preprocessors sharing the Rayon worker pool. |
| `MHYPRAPTOR_REQUIRE_TEMPORAL_FILL` | `0` | Permit explicitly reported structural coverage for unfinished profiles. |

The workflow exposes the partition thread count and epsilon, and fixes the verified `deterministic` preset. Effective partitioner version/settings, footprint controls and fill settings are recorded in `benchmark-results/inputs.json`. Reusing prepared inputs rejects a changed experiment configuration, alongside the existing input hashes, date and geometry checks. An unset fill-worker count is recorded as automatic selection rather than guessed from Python's CPU count.

The following remain explicit experiments:

- `geometry=paper-style` selects seven days, 200 m OSR candidates and a 200 s transfer limit. The production default remains 35 days.
- Both geometries now enable Gentian's upstream `--max-bus-transfer-meters 500` and `--prune-redundant-bus-footpaths`. The 500 m limit is nominal OSR walking cost (417 seconds at 1.2 m/s, rounded up, subject to the shorter global limit), with mixed-mode, explicit directed transfer and eligible rail-midpoint exemptions as implemented on main. Pruning is approximate and is applied before the shared timetable, routing index and partition are produced. The effective settings are stored in the geometry manifest and build metrics. All routing variants use the same reduced graph; Pareto gates measure HypRAPTOR parity on that graph, not equivalence to the unpruned transit network. The pinned main routing executable remains unchanged. See [Gentian bus pruning](gentian-bus-footpath-pruning.md).
- A finite partition-footpath radius changes only graph construction. `0` produces a route-only partition. Every legal directed transfer remains available for boundary discovery, fill-in, lower bounds and runtime routing. This is not the default paper graph.
- A positive backbone threshold assigns selected geographically wide routes to an additional always-full cell, capped by service-event mass and route count. The backbone is disabled by default so it cannot confound the partitioner comparison.
- `footpath_policy=count` records examined arcs with no retained next-ride event. The counter is taken before transfer legality checks and does not represent relaxations saved. `prune` additionally skips eligible PONG-only walks to non-endpoint stops with no retained ride in either direction; PING bounds and realtime routing are preserved.

Keep the GTFS snapshot, timetable, walking graph, query corpus and all other settings fixed when comparing one of these changes.

## Fill-in and query behavior

Each cell computes boundary-to-boundary profiles independently. Profiles sweep exact internal boarding departures on representative calendar-day windows, processing simultaneous departures together. This is a conservative alternative to the paper's optional incoming-arrival initialization. Transit-arrival labels and transfer-ready labels remain separate, so a round does not recursively chain footpaths.

A query supports up to five boardings; an inactive cell segment has a ride before and after it, leaving at most three internal boardings. Larger boarding or duration budgets, incompatible mode filters and realtime queries bypass the static partition filter. Endpoint activation uses boardable routes at the explicit OSR access stops and alightable routes at the explicit egress stops; it does not expand those endpoints through another walking step.

Temporal refinement receives a per-cell share of the remaining budget. `complete=true` means every source profile finished. When a deadline interrupts a cell, completed sources contribute their temporal witnesses and unfinished sources contribute a schedule-independent structural envelope. That envelope keeps all transports on positions with a feasible bounded-boarding entry/exit structure. The cell is reported as `structural_coverage=true`, **not** temporally complete. To evaluate a completed temporal fill, set `MHYPRAPTOR_REQUIRE_TEMPORAL_FILL=1`.

Witnesses group original transport IDs by retained stop sequence within each original route. They preserve original service calendars, so a position needed on one service day can remain on other active days. This can enlarge the fill and must be measured using service-weighted event counts. It is not a change to the source timetable.

The version-10 sidecar consists of metadata JSON and `.mhypraptor.bin`. Dense groups contain packed stops, original positions and projected FIFO event columns. Original transport IDs support reconstruction; full active cells continue to use the baseline mmap. The producer maps the written binary and checks retained arrival/departure times against the source before publishing metadata. The reader checks timetable and metadata digests.

For inactive routes, a scan-slot guard compares compressed and full `stop-count × FIFO-chain-count`. A route whose compressed groups do not reduce this proxy is scanned in full. This is a conservative heuristic, not a guarantee of better wall time. Diagnostics distinguish retained event mass, compressed groups and routes expanded by this guard.

## Artifacts, including failed preprocessing

The benchmark copies all available preprocessing products in a `finally` block. A partitioner exception, native error or timeout still preserves outputs written before the failure. It clears prior attempt outputs first so a failed rerun cannot publish stale successful diagnostics.

| Artifact in `benchmark-results/` | Contents |
|---|---|
| `inputs.json` | Input hashes, date, geometry and effective experiment settings. |
| `mt-kahypar-hypergraph.json` | Exact weighted graph passed to the partitioner, including footpath/stop mappings. |
| `mt-kahypar-vertex-partitions.json` | Raw route and auxiliary vertex cell assignments. |
| `mt-kahypar-route-partitions.json` | Assignments remapped to original route IDs for routing. |
| `mt-kahypar-partition-diagnostics.json` | Per-candidate settings, weights, cut metrics and selection. |
| `partition-boundary-diagnostics.json` | Full directed transfer boundaries, distances, cell-pair arcs and geographic overlap. |
| `partition-layout-diagnostics.json` | Service-weighted events, chain-stop slots and compressed layout. |
| `fill-in-stats.json` | Completed versus structural cells, completed sources, anchors and retained fill. |
| `mhypraptor-preprocess.log` | Streamed native and Python preprocessing output. |

Some artifacts cannot exist if the run fails before their producing stage. Hypergraph cut-edge counts, directed boundary locations and boundary memberships are distinct metrics; do not compare them as interchangeable counts. The published selected candidate, rather than the last candidate printed before a failure, identifies the proposed partition.

## Validation and acceptance

Run the small Python checks before a Swiss build:

```sh
python3 -m pip install 'mtkahypar==1.7.1'
python3 -m unittest discover -s benchmarks -p test_kahypar_partition.py -v
python3 -m unittest discover -s benchmarks -p test_swiss_mhypraptor.py -v
```

The partitioner tests exercise the native weighted hypergraph path and the CLI. Benchmark tests verify that failure/timeout artifacts survive, stale artifacts do not, and prepared inputs record and enforce experiment settings. These tests do not establish full-network transit parity.

The workflow keeps the pinned main executable and a same-executable unpartitioned control. All variants share the original timetable and routing index. Existing acceptance gates remain: zero Pareto objective mismatches, at least 5% fewer measured stop-event scans than main, and geometric-mean RAPTOR speedup greater than one. Structural coverage is explicitly reported; the optional strict temporal gate remains available. Passing these queries is limited evidence, so broader forward/reverse, calendar and transfer-rule testing remains necessary before production use.

## Historical context

Earlier revisions used sequential KaHyPar, positive auxiliary weights, reciprocal-footpath collapsing, an always-full backbone by default and a 200 m partition-only filter. Those graph and default-setting choices are superseded by the Mt-KaHyPar configuration above.

Run `46375216092` predates that migration. It completed one temporal cell and used structural coverage for seven. Many queries activated six to eight of the eight cells; the same-executable control measured a 0.955 stop-event scan ratio and 0.943× speedup. These results motivated better partition and fill diagnostics; they do not predict the new implementation's performance.

The subsequent failure in `choose_partition` passed a list of levels to a function expecting one assignment vector. It happened while formatting the selected candidate's diagnostic, before fill-in or query execution. Regression coverage now exercises selection and CLI output. The extreme-imbalance candidate printed immediately before that traceback was not the winning candidate in the complete log.


### Follow-up after Swiss run 46453910464

The 3% Mt-KaHyPar partition cut 9,413 full-transfer boundary memberships and preprocessing completed only one of eight temporal cells. The 35-day experiment scanned 99.5% of baseline events (0.979x against pinned main; 0.990x against the same executable). For a follow-up, default epsilon is relaxed to 20% and candidate selection prioritizes **full-transfer boundary memberships**, then uniform-stop expected active route-event mass, then weighted cut; a cell must have at least 25% of average transit mass. This is a targeted heuristic for the observed profile-source bottleneck, not a proof that the new candidate accelerates RAPTOR. The native Mt-KaHyPar cut is still validated and reported. Tight and loose balance require an explicit A/B comparison on the same input snapshot. Keep full Pareto and 5% scan-reduction gates; do not interpret a structurally covered cell as a completed temporal profile.


### Version 11: Section 4.2 arrival-initialized rRAPTOR

The previous initialization enumerated **cell-local departures**, which was not the optimization described by Delling et al., ATMOS 2017, Section 4.2 (p. 8:6). The new per-cell source collector enumerates calendar-active arrivals of **outside-cell routes** at the source cut stop, plus arrivals followed by a legal single incoming directed transfer. It applies actual station/GTFS transfer minima before starting the profile and maps actual UTC arrival days to the existing internal-calendar equivalence classes (retaining time of day). Anchors are deduplicated and swept in descending order. The first internal ride now uses ordinary FIFO chain selection with the external ready time; all later rounds reuse the existing directed-transfer, bounds and witness logic. An empty external-arrival set produces no source witnesses, rather than inventing departures. No fallback is silently relabeled temporal, and all profile completeness, Pareto parity, scan and speed gates remain in place. A previous internal-departure strategy can still be compared from historical runs. Correctness and preprocessing performance on the full Swiss network must be verified by CI; this change alone is not a proof of faster queries.


### Incremental fill-in preprocessing (source-workspace / external-event caching)

This experimental revision retains *one label state per source* across descending arrival anchors as required by rRAPTOR; independent sources must never share labels. The Rayon pool now dynamically schedules cut-stop source profiles with `for_each_init` and reuses per-worker scratch arrays across sources. A bounded `MHYPRAPTOR_EXTERNAL_CACHE_EVENTS` (default 3,000,000 physical arrival timestamps) caches outside-route arrivals at predecessor stops shared by multiple cut-stop sources, without changing directed transfer times or calendar tests. A source with >=64 distinct external anchors also enumerates its calendar-active cell-local first boardings once and skips anchors that add no newly boardable departure since the most recent retained anchor; this is a conservative profile-dominance optimization, not an approximation by sampling calendar days. The cache can be disabled with `MHYPRAPTOR_EXTERNAL_CACHE_EVENTS=0` for controlled A/B comparison. Periodic logs report attempted/completed profiles, raw and skipped anchors, route/stop scans, FIFO lookup calls and probes, improved labels, and directed transfer edges. Source-level timeout safety remains unchanged: incomplete profiles are never published as complete, and the residual structural envelope covers unfinished sources. Keep the original benchmark acceptance gates and verify equivalence of cached and uncached sources, including overnight service days and prohibited transfers.

Important limitations: this revision does not yet implement an incremental FIFO-chain cursor across successive anchors, independent compact fill-in route IDs, or a fully event-driven RAPTOR route scanner. These would need independent correctness tests and CI performance evidence before enabling them.


### First-round incremental FIFO selection (rRAPTOR)

In the descending external-arrival profile sweep, round one can board only at the entry source. For each source-local (route, FIFO chain, boarding position), remember the selected service-active transport and service day from the preceding anchor. If an earlier anchor selects the same trip, its downstream physical arrivals and witnesses were already evaluated and persist in the per-source profile labels. Skip the redundant stop-event scan. When the selection changes, scan only the newly selected trip from the boarding position to the last structurally useful alighting position. This applies only to the first round; later rounds keep the original full route scanner, directed transfer rules and boarding-limit bounds. The technique is an implementation optimization of the rRAPTOR latest-first preserved-label principle (Delling et al., 2017, Sections 2 and 4.2), not an additional claim made by the paper. The progress log now exposes `first_round_new` and `first_round_reused`. Verify that `first_round_reused` grows on busy interchange profiles and that recorded stop-event scans fall without any Pareto mismatch. An artificial two-arrival fixture tests that a repeated selected first trip retains its witness without rescanning. Do not enable unrestricted skipping for later RAPTOR rounds: their boarding labels depend on prior-round transfer propagation.


### Paper-evaluated incident-cell fill-in (experimental)

By default `MHYPRAPTOR_FILL_VARIANT=incident`. For each cut stop, the processor identifies all transit-route cells incident to the stop (plus cells assigned to its directed cross-cell transfers), and runs one rRAPTOR departure profile on the union of these cells. Cut stops with equal incident-cell masks share a prebuilt cell-local network. The resulting trip/stop-event witnesses are attributed back to the owning cell. This matches the *first* limited fill-in variant used in Delling et al. §4.2 and §5, unlike the earlier per-cell-only variant. Set `MHYPRAPTOR_FILL_VARIANT=one-cell` for the previous method. The incident variant deliberately initializes at internal service departures, not the external arrival events specific to the second, one-cell variant.

The incident variant's independent groups can be scheduled concurrently using `MHYPRAPTOR_CELL_WORKERS` while nested source profiles use a single shared Rayon pool. An incomplete group causes every participating cell to retain its entire original route set and be marked incomplete, so it cannot cause a false Pareto-preservation certificate. A completed group contributes its route/trip/position witnesses to the owning cells; duplicate positions are unioned.


### Direct pure-fill-in adjacency and compression cost gate

At index load, construct a dedicated stop-to-pure-fill-in route adjacency for compressed-profitable routes. RAPTOR marking handles full routes from normal adjacency and compressed route groups directly, avoiding per-original-route compressed membership scans. A compressed group scan is enabled only if the estimated cost, including marking/iteration overhead, is at least 20% below the original full scan. Measure group scans, marking time and stop-event scans separately. This guard is a runtime heuristic, not a proof of optimal packing.


### Mask fallback and major hubs

The mask now prints the precise failure category and actual source/destination cell bitsets. A large interchange can legitimately have many adjacent route cells; **never arbitrarily choose one** to make metrics look better. A source/target cut stop can safely omit its active cells in §4.3 only when its boundary-to-boundary journeys are globally covered by an unrestricted fill-in, not merely by an incident-cell search. The incident-cell variant therefore continues to include all directly incident route cells. The fallback diagnostics distinguish unsupported queries, absent route endpoint cells and saturated masks (including incomplete cells).

### Paper §4.3 restricted walking

The online Nigiri-derived RAPTOR implementation already propagates walking in an intermediate step from an immutable post-ride `tmp_` round to transfer-ready labels, without cascading a footpath's result into another footpath scan of the same round. The Swiss benchmark now explicitly exercises the conservative `prune` mode: in non-PING rounds without realtime, it skips only a directed footpath ending at a stop that has neither a possible forward nor reverse boarding route in the current mask and is neither an OSR access nor egress endpoint. Exact GTFS directional minima and prohibitions are still applied to every surviving transfer. The existing Pareto comparison must pass; if it fails, revert to `off` and investigate instead of weakening the oracle.


### Complete HypRAPTOR-cr pure route regrouping (v12)

Pure fill-in routes now have independent, compact route IDs rather than being aliases of original `RouteIdx`. When loading the compressed mmap, regroup groups from all original routes by the **exact reduced packed-stop sequence** (including direction and accessibility boarding/alighting flags). One pure route can contain several independent transport chains originating from completely different original routes. Each group retains the original `TransportIdx`, original service calendars and timing columns for exact schedule checks, realtime-suppression parity and journey reconstruction. The runtime marking stage uses a separate stop-to-pure-route adjacency and a parallel pure-first-position array, while original full-route marking only scans routes from active source and destination cells. Inactive covered cells contribute pure routes, never full original routes based on an estimated compression-cost threshold. An incomplete (uncertified) cell remains fully scanned for correctness. This is true independent route regrouping at **query-load time**; the on-disk CR sidecar still serializes each reduced trip group beneath its original route for provenance and validation. Migrating the on-disk CR to the independently regrouped layout is a subsequent storage optimization, not required for independent runtime scanning. 

The pure-route scan currently iterates member FIFO chains individually, preserving original transport identities and exact calendar matching. Validate the same-binary Pareto-frontier oracle, mark/scanned event ratios, memory footprint, and query-time route-scan/marking milliseconds on the Swiss benchmark. We must not assert a speedup without this evidence.

### Consolidated FIFO chains (CR v13)

The CR writer now groups reduced trips across original route and cell IDs by exact packed stop sequence, then rebuilds non-overtaking event-major FIFO chains. Trips must share the same day-offset vector and preserve every event's chronological order; incompatible trips are separated. The query scans these mmap-backed chains directly, filters columns by original route eligibility (so full active-cell trips are not scanned again), and receives the selected column directly from the FIFO selector. Original per-route groups remain as provenance and for comparison; this version temporarily stores both original group and consolidated timing arrays. Rebuild v12 sidecars. The cost guard uses consolidated costs for non-shared original routes and does not undo shared patterns. The layout JSON includes pre/post-consolidation chain and chain-stop-slot counts. `groups_scanned`/`groups_considered` now count consolidated FIFO chains, not original trip groups. The service-day witness union is unchanged; this change does not establish a speedup until the Swiss Pareto and performance gates pass.

### Service-day-specific fill-in (CR v14)

Each retained ride carries its original UTC transport-start day. Witness accumulation ORs day masks per original stop position, then groups identical reduced patterns across the days that actually use them. A recurring trip may have distinct reduced stop sequences on disjoint dates. Completed-source and incident-group merges preserve the day dimension. Unfinished structural coverage retains all applicable original operating dates. The CR v14 binary interns 512-bit masks and stores u32 mask references in both provenance groups and consolidated FIFO columns; the lookup intersects each column's retained mask with the original service calendar and computes event-day coverage from the retained mask. Reconstruction checks the day-specific original stop positions. Overnight events use the trip start day rather than the event's UTC date.

For correctness, preprocessing now sweeps exact UTC anchor dates, without representative-day collapse. The previous persistent sweep could reuse labels across dates, so adding a date to its witnesses alone would not safely expand equivalence classes. This may increase preprocessing time; a future optimization can prove and implement class-local profiles and calendar lifting. The benchmark logs retained service stop events rather than charging each variant for all original operating days. Rebuild v13 sidecars; the original group timing arrays remain for provenance/diagnostics. Existing Pareto and scan gates remain unchanged.

### Corrected Gentian timing-profile serialization

The Swiss service-day-specific run completed every cell but failed during FIFO consolidation. The v6 Gentian assembler wrote departure(i) before arrival(i) at intermediate stops, whereas `event_time`, the main RAPTOR scanner and the fill-in compiler expect arrival(i) at slot 2*i-1 and departure(i) at slot 2*i. A positive dwell therefore produced decreasing event offsets. The encoder now emits the intended v6 order and verifies decoded elapsed seconds. The fill-in builder validates every interned profile before partitioning, and the consolidation assertions retain transport/mask/slot diagnostics; no times are sorted, clamped, or dropped to conceal the error. The Swiss benchmark uses the corrected experimental Gentian to build the single shared timetable, records its revision, and retains the unmodified pinned main routing executable and all acceptance gates. Regenerate previously compiled timetables and their dependent indexes; the intended v6 wire format is unchanged, so older binaries are not automatically migrated. Historical measurements with inverted dwell slots are not directly comparable to the corrected workload.

### Station-aware partition and calendar-aware scan costs (follow-up to run 46844288159)

The corrected timetable run passed Pareto parity but scanned 99.2% of main's stop events (0.937x speedup, 0.948x against the same executable). Nine of 17 median route masks activated every cell. FIFO consolidation reduced 53,099 chains to 45,534 and 515,693 chain-stop slots to 455,133, but the all-calendar cost guard still expanded thousands of routes. Runtime footpath filtering did not reduce the number of edges examined.

The next experiment adds soft parent-station route hyperedges (`MHYPRAPTOR_STATION_AFFINITY`, default 1; range 0..8), preserves all physical platform and footpath data, and scores balanced partition candidates by the expected active transit mass of station plus one-hop walking catchments, then full-transfer boundary memberships and weighted cut. The catchment score is a workload-independent proxy for multi-stop OSR access, not a routing restriction or a proof of lower latency. The workflow retains eight cells by default and exposes a partition-cell input for ablations. All-cells-active masks return before building compressed membership vectors. The footpath policy defaults to off, with count/prune still available for controlled experiments.

The expansion guard now estimates the maximum compressed chain-stop slots over any two consecutive UTC event days for nonshared routes, rather than charging all service-day-specific patterns to every query. This is a heuristic only; longer queries remain correct. The query marks and scans only pure routes/chains whose event-day union intersects the inclusive boarding window from actual marked previous-round ready labels to the round's destination bound. This is direction-aware and covers overnight runs, retained profile labels and reversed PONG passes. It is conservative (the union may include disabled origin routes), and exact per-column calendars and route eligibility still apply. The existing format, temporal fill coverage, full transfers, Pareto checks and strict performance acceptance thresholds are unchanged.

### Parallel diagnostic experiments (existing Swiss workflow)

The existing `.github/workflows/swiss-mhypraptor.yml` runs a matrix on pushes to `experiment/swiss-mhypraptor`. One prepare job downloads and validates a shared GTFS/OSM snapshot and pins the Atlas revision. Independent runners with separate PostGIS services download the exact same snapshot, verify its hashes, and run their own builds, fill-ins and benchmarks. Matrix fail-fast is disabled; every job uploads uniquely named results even when an acceptance gate fails. Runner concurrency is subject to GitHub quotas. The default matrix compares direct 8-way stop-event partitions at epsilon .20 and .30, recursive bisection into 4/8/16 cells, and 8/16-cell FIFO-slot and lookup-adjusted weights, plus 8-cell trip-instance and stop-count weights. All keep the logarithmic edge weighting and use the same station-affinity setting. Local recursive balance limits compound across levels; final leaf weights and assignment hashes are reported. The query runtime remains flat. For a single configuration, use `partition_cells` (e.g. `2,2,2`) and `vertex_weight`; the `partition_only` switch skips temporal profiles and query benchmarks.

Per-job `diagnostic-samples.json` holds separate, unmeasured unrestricted, mask-only, retained-routes and compressed passes, including original per-cell scan workload, endpoint traces, marking and selection rejects and phase statistics. The retained-routes ablation scans all original events on retained routes; it is not the paper's flagged-event HypRAPTOR-r. `partition-fragmentation-diagnostics.json` gives daily chain slots, group fragmentation, pure-route provenance and top expansion routes. The preprocess log records marginal witness counts (source-level contributions depend on parallel merge order). `acceptance.json` records measured performance/parity before the detailed passes, and the original gates are unchanged. Diagnostic task timers are summed worker times, not wall time; detailed pass latencies are not compared as performance results. Hardware perf counters and the true event-flag variant are separate future work.

### Cut-stop endpoint experiment

The Swiss workflow now selects `MHYPRAPTOR_FILL_VARIANT=one-cell-departure`. This uses ordinary internal departure anchors in individual cells, with all actual cut hyperedges and operational cross-cell transfer endpoints as boundaries. The boarding budget is five rather than three because a query may begin and end at a cut stop. Only complete cell profiles permit endpoint cell exclusion; incomplete cells remain full. The existing incident and external-arrival one-cell variants retain their prior endpoint activation. Set `MHYPRAPTOR_CUT_ENDPOINTS=0` to disable endpoint exclusion on the same sidecar for comparison. Endpoint diagnostics report raw_cells, omitted_cells and certified_endpoint_cells. This is an experimental adaptation requiring Pareto parity verification, not a demonstrated speedup.


### Original-route masked FIFO experiment (sidecar v15)

The query marks each original route once. It uses subsequences of the original FIFO chains, separated only by identical retained stop-position patterns, with distinct onboard labels for these lanes. This preserves FIFO dominance even when trips have different marked events. No reduced route or FIFO chain is regrouped across original routes. The v15 sidecar removes the duplicate globally regrouped timing columns. Retained service-start-day masks are shifted by the actual event-day offsets; at load time each lane receives a service-day column bitset. Each round resolves the enabled lane list once for work estimation and scanning. Forward and reverse lookups skip ineligible columns using the same original FIFO ordering. Full endpoint/incomplete cells, the cost guard and reconstruction provenance remain intact. Historical diagnostic field names are retained for benchmark compatibility; “consolidated” now refers to the original-route masked lanes. Rebuild the sidecar with v15; v14 is rejected.


## Native FIFO position-pruning experiment A–H

The next matrix holds the direct eight-cell weighting, transfer policy and corpus fixed except for the stated ablations. A is same-executable original RAPTOR, B retains complete original routes, C uses original FIFO position masks, D adds precomputed original-column service-day eligibility, E enables certified cut-stop endpoint activation, F combines D/E, G changes only to recursive 2×2×2 partitioning, and H adds an experimental 100 km nearest-endpoint distance threshold (below it, scan the unpartitioned network). The threshold is a profitability heuristic, not an admissibility rule. Native cases disable the legacy compressed-scan cost guard; the old guard estimates copied-lane costs and would obscure the comparison.

The native kernel iterates original positions by clearing the lowest set bit of directional u64 words, uses original chain event offsets, and maintains independent onboard state for each retained position/service-day lane. Original-column mask IDs prevent a retained service on one day from admitting another day; D/F/G/H additionally skip calendar-ineligible columns using the existing bitset lookup. Full routes and native lanes share the same generic FIFO scan body. Realtime still disables the static mask. The existing compressed sidecar is retained for compatibility and reconstruction; this experiment does not yet reduce its on-disk size. The old CR scanner remains selectable for comparison.

The workflow uses the shared snapshot and identical 1,000 station-pair corpus. Preserve zero Pareto mismatches and inspect distance-band p95, event counts, native stop slots, route marking, lookup probes, and same-executable speedup. Named-query gates are 1.05x vs pinned main, >1x vs unpartitioned same binary, and <0.95 event ratio (A is correctness-only). For a merge, additionally require at least 15% fewer medium/long-distance stop slots and no material short-distance or p95 regression; inspect the distance report rather than treating the named-query gate as a merge approval.

Native-mode loading now shares mmap-backed position and stop slices and retains only the original route length instead of copying its full stop sequence. The compressed calendar table is allocated only for the legacy scanner, avoiding a duplicate per-lane day×column table in native modes. The existing on-disk CR sidecar is still required. Regression coverage compares the native kernel directly against the compressed kernel for two different sparse position patterns on alternating original columns, both directions and multiple service days, including midnight crossings and positions spanning multiple bitset words.

Final acceptance records correctness after both named and random queries and diagnostic passes, plus a separate `merge_candidate` flag. The medium/long event gate uses paired queries at least 20 km apart and the unpartitioned same-executable denominator. The short (<20 km) and overall p95 gates allow 5% runner noise; their actual ratios remain in the artifact. A is correctness-only. A passing named-query gate is not sufficient for a merge.


### Relaxed-balance and guarded scan follow-up (run 47710313005)

The prior F/G cases saved 22.9%/26.3% of fixed-corpus stop events but achieved only 0.727x/0.729x geometric RAPTOR speedup against main. The follow-up matrix uses eight direct cells at epsilon 0.20 (minimum fraction 0.25), 0.55 and 0.85 (minimum fraction 0.05), plus compact-lane, 20 km unrestricted fallback, and 12-cell variants. All enable certified cut endpoints and the conservative existing full-route cost guard. Every candidate still needs positive transit weight and valid native assignments; routing never discards a transfer merely because it crosses a cell. The full-transfer endpoint-mass/boundary proxy still chooses among seeds. Single-run dispatch defaults to 0.55/0.05; standalone partition-helper defaults remain unchanged.

Round planning reuses two contiguous scratch vectors for eligible lane IDs/start positions and route offsets, rather than allocating two vectors per route per round. Native calendar mode trusts its exact retained service-start-day column mask instead of rechecking it for each selected candidate; original service calendars and realtime checks remain intact. Native mode without a calendar mask retains the previous eligibility check. Existing forward/reverse multiday parity tests cover these paths. Random query budget exhaustion is recorded as a failure, not skipped as out-of-region, and later pairs are still evaluated. Acceptance thresholds are unchanged. These changes are hypotheses until the new run supplies measurements.
