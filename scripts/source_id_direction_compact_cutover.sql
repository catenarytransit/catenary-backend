\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='30s';
-- Use a short transaction only after all the expensive copy/parity work.
LOCK TABLE gtfs.direction_compaction_state IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT phase FROM gtfs.direction_compaction_state)<>'verified' THEN
        RAISE EXCEPTION 'Exact parity is not verified';
    END IF;
END $$;
LOCK TABLE gtfs.direction_pattern,gtfs.direction_pattern_compact IN ACCESS EXCLUSIVE MODE;
SELECT gtfs.direction_compaction_check_dependencies('gtfs.direction_pattern');
ALTER TABLE gtfs.direction_pattern RENAME TO direction_pattern_legacy;
\ir source_id_direction_compact_numeric_interfaces.sql
-- Support old SELECT clients without keeping repeated strings on disk.
CREATE VIEW gtfs.direction_pattern AS
SELECT chateau, direction_pattern_id, stop_id, stop_sequence, arrival_time_since_start, departure_time_since_start, interpolated_time_since_start, onestop_feed_id, attempt_id, stop_headsign_idx
FROM gtfs.source_direction_pattern;
-- Preserve legacy read grants; maintenance functions are SECURITY INVOKER
-- and need the same SELECT/UPDATE/DELETE access on the new backing table.
-- Do not grant INSERT on the legacy compatibility view.
DO $$
DECLARE a record; target_role text;
BEGIN
    FOR a IN SELECT x.grantee,x.privilege_type,x.is_grantable FROM pg_class c
        CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) x
        WHERE c.oid='gtfs.direction_pattern_legacy'::regclass AND x.grantee<>c.relowner
          AND x.privilege_type IN ('SELECT','UPDATE','DELETE')
    LOOP
        target_role:=CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(a.grantee)) END;
        EXECUTE format('GRANT %s ON gtfs.direction_pattern_compact TO %s%s',a.privilege_type,target_role,
            CASE WHEN a.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END);
        IF a.privilege_type='SELECT' THEN
            EXECUTE format('GRANT SELECT ON gtfs.direction_pattern TO %s%s',target_role,
                CASE WHEN a.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END);
        END IF;
    END LOOP;
END $$;
-- Both heaps are frozen until a separate operator decision.
UPDATE gtfs.direction_compaction_state SET phase='cutover',updated_at=clock_timestamp();
COMMIT;
SELECT phase,copied,verified,pg_size_pretty(legacy_bytes) AS old_total,
       pg_size_pretty(pg_total_relation_size('gtfs.direction_pattern_compact')) AS compact_total
FROM gtfs.direction_compaction_state;
