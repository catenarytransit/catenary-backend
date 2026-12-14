# Swiss sparse boarding / FIFO calendar experiment

Baseline: main merged into the experiment branch `21bcfb5f46ada3d8fb437e0728ea15c39b3834bb`. Reuse the existing Swiss production kernel A/B workflow and its shared GTFS/OSM fixture, 1,000 identical station pairs, 20 warmups, ABBA order, four workers, exact-second frontiers, p95 and geometric speedup gates.

## Hypotheses
- Track both ends of the directional marked boarding span using two u32 positions (same per-route storage as one usize on a 64-bit host). A chain without an onboard transport can stop at the last boarding opportunity; a small shared bitmap skips unmarked gaps in multi-chain routes. After boarding, scan the complete downstream suffix. This preserves pickup/dropoff, repeated stops, both directions and realtime-suppressed static instances.
- Iterate marks directly and avoid allocating a route list or estimating work for small serial rounds. For parallel rounds, retain weighted worker assignment and stop the threshold check as soon as the required work is established.
- Use the common per-slot event-day shift of a FIFO chain to compare absolute offsets, restrict service days to the timetable and avoid a duplicate calendar check when an active-column bit already proves eligibility. Realtime filtering still applies per candidate.

No timetable/index format changes or new persistent caches. Production PING/PONG semantics, transfer rules, and exact seconds are unchanged. The existing tests run for both variants; the candidate adds focused no-service route scans and overnight long-chain masks with realtime suppression tests.

## Upstream comparison

Nigiri [#456](https://github.com/motis-project/nigiri/pull/456) (known journey destination bounds) and marked-route traversal are already substantially represented in Edelweiss. [#436](https://github.com/motis-project/nigiri/pull/436) (Morton ordering) and [#482](https://github.com/motis-project/nigiri/pull/482) (identical transport merging) are promising independent compiler experiments: they change timetable layout or identities and are deliberately excluded from this same-binary-fixture comparison. GPU and multi-criteria changes are also outside the scalar CPU experiment.

## Acceptance

Require 1,000 comparable queries, no timeouts or frontier mismatches, at least 800 nonempty queries, geometric speedup >= 1.05x and candidate p95 <= 105% of baseline. Compare stop-event and transport-probe counters, route scan time and peak RSS in the existing artifacts. No claimed speedup until the workflow succeeds.
