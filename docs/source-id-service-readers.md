# Phase 2a: source-scoped service query joins

This PR follows the source registry/Gentian expansion. It does not write or
rewrite any schedule table or change public API/GTFS identifiers. Apply the
new metadata-only migration before restarting affected binaries. If services
use restricted DB roles, grant SELECT on the new source views to the existing
authorized role, as for phase 1. Legacy binaries can keep running.

## Migrated paths

- Shared Maple v2 timing, stop, pattern and route metadata: Aspen ingest,
  trip-ID assignment, Birch boards/trip responses, Spruce departure readers
  and Ramonda shared nearby/trip paths. Resolve existing text input keys at
  the SQL boundary and use source_id for exact structure/pattern joins.
- Shared stop-first legacy itinerary and nearby route eligibility SQL:
  keep existing chateau/stop filters, OFFSET 0 fences, route-type filters
  and output fields, while using numeric join keys in intermediate CTEs.
- Directory route details and transfer candidates: use exact source scope
  while preserving cross-feed spatial transfers and existing pattern ranking.
- Edelweiss response enrichment: use source_id for the selected trip's
  itinerary, shape, direction and agency joins. Preserve feed fallback and
  route ranking when the compiled attempt is no longer present.
- New source_shapes, source_agencies and source_ingested_static views.
  Agencies use static_onestop_id, unlike the other GTFS tables.

Existing QueryableByName response DTOs ignore the added source_id result
column; text keys remain available for API responses. No externally
visible identity or Gentian binary format changes.

## Deliberate scope and rollout

This is a reader-join migration, not complete backend storage conversion.
Chateau-scoped discovery, many Diesel model queries, Maple writers/cleanup,
and in-memory keys/public protobufs remain unchanged. No attempt to infer
a unique source from a chateau or to select just the newest attempt.
Rows without a source registry entry are not visible through source views:
verify retained production attempts and investigate any orphaned source
keys before rollout. The new views still use text-keyed backing indexes;
joins may be slower until physical compaction. Compare real query timings
before enabling in production; use old binaries if regressions appear.

1. Confirm all completed retained attempts have registry entries.
2. Apply the additional metadata-only migration; no source backfill required.
3. Build/deploy one canary service at a time; compare trip details, boards,
   nearby results, route patterns, transfers, and realtime metadata.
4. Run existing SQL regression fixtures for repeated stop occurrences,
   overlapping feed/attempt IDs and coach filtering plus Swiss import tests.
5. Roll back affected binaries first if needed; leave additive views installed.

Next PRs: migrate remaining Diesel queries and service-local in-memory
identity joins; implement compact source_id-keyed storage plus Maple
publication/cleanup with explicit per-attempt parity and rollback. Never drop
legacy tables until all relevant readers and writers are compatible. With
~5 GB free, measure external tablespace and WAL headroom before physical work.
