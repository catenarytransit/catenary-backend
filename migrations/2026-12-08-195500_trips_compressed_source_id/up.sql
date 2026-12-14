-- Expand only. Heavy backfill and physical cutover are operator-run.
SET LOCAL lock_timeout='3s';
ALTER TABLE gtfs.trips_compressed ADD COLUMN source_id integer;

-- Preserve the textual DTO for clients which actually need provenance.
CREATE VIEW gtfs.legacy_trips_compressed AS
SELECT onestop_feed_id, trip_id, attempt_id, service_id, trip_short_name, direction_id, block_id, wheelchair_accessible, bikes_allowed, chateau, frequencies, has_frequencies, itinerary_pattern_id, route_id, start_time
FROM gtfs.trips_compressed;
DO $$
DECLARE a record; role_name text;
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class WHERE oid='gtfs.trips_compressed'::regclass AND relrowsecurity)
       OR EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.trips_compressed'::regclass AND attacl IS NOT NULL) THEN
        RAISE EXCEPTION 'Review trips_compressed RLS/column ACLs before adding a legacy reader';
    END IF;
    FOR a IN SELECT x.grantee,x.is_grantable FROM pg_class c
      CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) x
      WHERE c.oid='gtfs.trips_compressed'::regclass AND x.privilege_type='SELECT'
    LOOP
        role_name := CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(a.grantee)) END;
        EXECUTE format('GRANT SELECT ON gtfs.legacy_trips_compressed TO %s%s',role_name,
            CASE WHEN a.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END);
    END LOOP;
END $$;

-- Covers legacy and current Maple writes during backfill. The trigger is
-- removed at cutover. An existing mapping requires only a registry lookup.
CREATE FUNCTION gtfs.trips_compressed_fill_source_id() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    NEW.source_id := gtfs.ensure_source_id(NEW.onestop_feed_id,NEW.attempt_id);
    RETURN NEW;
END $$;
CREATE TRIGGER trips_compressed_fill_source_id
BEFORE INSERT OR UPDATE OF onestop_feed_id,attempt_id ON gtfs.trips_compressed
FOR EACH ROW EXECUTE FUNCTION gtfs.trips_compressed_fill_source_id();
