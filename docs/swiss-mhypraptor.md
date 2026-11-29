# Swiss flat HypRAPTOR experiment

The benchmark retains the original branch, binary and environment names for compatibility. The experiment now uses one flat eight-cell KaHyPar route partition with explicit footpath vertices, not a multilevel/root profile. See Delling et al., ATMOS 2017, DOI 10.4230/OASIcs.ATMOS.2017.8, sections 4.1–4.3.

Each cell computes boundary-to-boundary profiles independently. Only completed cells may discard routes or events. The original timetable and routing index remain identical to main. Inactive completed cells scan the union of witnessed stop positions and original transport IDs; this is a conservative sparse representation, not the paper's fully regrouped pure fill-in routes. Reconstruction enforces the same restriction. Active cells and unfinished cells are unrestricted; realtime, incompatible modes and larger query budgets bypass the filter.

The profile still uses departure anchors over representative calendar days rather than the paper's incoming-arrival anchor optimization. Exact parity with all GTFS transfer rules and the full production query space remains to be established; keep this experimental. The Swiss benchmark rejects Pareto mismatches, insufficient stop-event scan reduction and a geometric mean RAPTOR slowdown. Gentian and preprocessing logs are streamed to Actions and preserved as artifacts.


## Flat HypRAPTOR-cr format (v7)

The metadata JSON is paired with a .mhypraptor.bin file. Binary cells contain sorted original route IDs and dense groups of trips sharing an identical retained stop sequence within each original route. Each group contains packed stops, original positions and projected FIFO event-major columns; transport IDs remain global for reconstruction. Both files are tied to the timetable and the binary to the metadata digest. Full active cells still use the baseline mmap; they are not copied. The experimental fill uses external arrivals plus directed transfer minima as anchors (ATMOS 2017 §4.2), maps equivalent internal calendar days, and allows up to three internal boardings for the five-boarding query limit because an inactive segment must have a ride on either side. Unsupported or realtime queries retain unrestricted routing. Exactness and speed must be checked by CI, not inferred from the format.

Validation: the producer maps the written binary and compares every retained arrival and departure against its source timetable before publishing the metadata. Unit tests exercise direction-sensitive cut memberships and forward/reverse projected FIFO selection across midnight and inactive service dates. KaHyPar partitions with footpath-only cells are rejected rather than silently reducing the number of transit cells.


### Preprocessing correction after the 103-million-anchor run

External arrival anchors are no longer expanded through all incoming footpaths. The builder sweeps actual internal boarding events on equivalent service days. For any entry time, every feasible internal journey has an actual first departure at or after that time; retaining witnesses for the internal departure profile is conservative. Simultaneous departures are processed as one anchor, and the first RAPTOR round directly relaxes their downstream arrivals instead of searching all routes and FIFO chains again. Subsequent rounds retain the existing directed transfer rules and FIFO search. This is an offline work reduction, not a calendar sample or a relaxed benchmark gate.
