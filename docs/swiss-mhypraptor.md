# Swiss flat HypRAPTOR experiment

The benchmark retains the original branch, binary and environment names for compatibility. The experiment now uses one flat eight-cell KaHyPar route partition with explicit footpath vertices, not a multilevel/root profile. See Delling et al., ATMOS 2017, DOI 10.4230/OASIcs.ATMOS.2017.8, sections 4.1–4.3.

Each cell computes boundary-to-boundary profiles independently. Only completed cells may discard routes or events. The original timetable and routing index remain identical to main. Inactive completed cells scan the union of witnessed stop positions and original transport IDs; this is a conservative sparse representation, not the paper's fully regrouped pure fill-in routes. Reconstruction enforces the same restriction. Active cells and unfinished cells are unrestricted; realtime, incompatible modes and larger query budgets bypass the filter.

The profile still uses departure anchors over representative calendar days rather than the paper's incoming-arrival anchor optimization. Exact parity with all GTFS transfer rules and the full production query space remains to be established; keep this experimental. The Swiss benchmark rejects Pareto mismatches, insufficient stop-event scan reduction and a geometric mean RAPTOR slowdown. Gentian and preprocessing logs are streamed to Actions and preserved as artifacts.
