\set ON_ERROR_STOP on
SELECT phase,copied,verified,last_feed,last_attempt,last_pattern,last_sequence,updated_at,
       tablespace_name,pg_size_pretty(legacy_bytes) AS original_total,
       pg_size_pretty(pg_table_size('gtfs.direction_pattern_compact')) AS compact_heap,
       pg_size_pretty(pg_indexes_size('gtfs.direction_pattern_compact')) AS compact_indexes,
       pg_size_pretty(pg_total_relation_size('gtfs.direction_pattern_compact')) AS compact_total,
       round(100.0*(legacy_bytes-pg_total_relation_size('gtfs.direction_pattern_compact'))/
             nullif(legacy_bytes,0),2) AS allocated_reduction_pct
FROM gtfs.direction_compaction_state;
SELECT slot_name,active,pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)) AS retained_wal
FROM pg_replication_slots WHERE restart_lsn IS NOT NULL;
