-- Pause Maple while applying this lossless read-model migration.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '0';
LOCK TABLE gtfs.rail_map_corridors IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE gtfs.rail_display_corridors (
 source_id integer NOT NULL REFERENCES gtfs.source_registry(source_id),
 corridor_id text NOT NULL,
 onestop_feed_id text NOT NULL, chateau text NOT NULL,
 scope text NOT NULL, group_id text NOT NULL, route_type smallint NOT NULL,
 agency_id text, route_label text, color text, text_color text,
 stop_to_stop_generated boolean NOT NULL, allowed_spatial_query boolean NOT NULL,
 original_segment_id text, route_id text, source_shape_id text,
 from_station_id text, to_station_id text, from_node_id text, to_node_id text,
 routes text[], length_m double precision NOT NULL,
 geom geometry(LineString,3857) NOT NULL,
 geom_z9 geometry(LineString,3857) GENERATED ALWAYS AS (ST_Simplify(geom,75.0,true)) STORED,
 geom_z11 geometry(LineString,3857) GENERATED ALWAYS AS (ST_Simplify(geom,20.0,true)) STORED,
 PRIMARY KEY(source_id,corridor_id)
);
CREATE TABLE gtfs.rail_corridor_membership (
 source_id integer NOT NULL, corridor_id text NOT NULL,
 scope text NOT NULL, group_id text NOT NULL, route_type smallint NOT NULL, segment_id text NOT NULL,
 start_m double precision NOT NULL, end_m double precision NOT NULL, reversed boolean NOT NULL,
 PRIMARY KEY(source_id,scope,group_id,route_type,segment_id),
 FOREIGN KEY(source_id,corridor_id) REFERENCES gtfs.rail_display_corridors(source_id,corridor_id) ON DELETE CASCADE,
 CHECK(start_m>=0 AND end_m>=start_m)
);
CREATE INDEX rail_display_member_measure_idx ON gtfs.rail_corridor_membership(source_id,corridor_id,start_m,end_m);
CREATE FUNCTION gtfs.rail_display_key(p_scope text,p_group text,p_type smallint,p_segment text)
RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT md5(jsonb_build_array(p_scope,p_group,p_type,p_segment)::text)
$$;
CREATE FUNCTION gtfs.rail_display_contract_feed(p_feed text)
RETURNS boolean LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT p_feed IN ('f-sncb','f-networkrail','f-trenitalia~netex','f-ez-renfeoperadora','f-u-se')
$$;
-- Detailed rows remain the membership authority. Measures are projected metres,
-- not geographic metres. The deployment uses a one-to-one copy; fresh Maple
-- imports contract exact endpoint chains for the selected feeds.
CREATE FUNCTION gtfs.rebuild_rail_display(p_source integer,p_contract boolean DEFAULT false)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
 src gtfs.source_registry%ROWTYPE; seed record; edge record;
 current_id bigint; next_id bigint; node bytea; backwards boolean;
 total double precision; next_total double precision; vertices integer;
 parts geometry[]; member_ids bigint[]; starts double precision[];
 ends double precision[]; directions boolean[]; display_id text; merged geometry;
 n bigint := 0;
BEGIN
 SELECT * INTO STRICT src FROM gtfs.source_registry WHERE source_id=p_source;
 PERFORM pg_advisory_xact_lock(193582112,p_source);
 DELETE FROM gtfs.rail_display_corridors WHERE source_id=p_source;
 IF NOT p_contract OR NOT gtfs.rail_display_contract_feed(src.onestop_feed_id) THEN
  INSERT INTO gtfs.rail_display_corridors (
   source_id,corridor_id,onestop_feed_id,chateau,scope,group_id,route_type,agency_id,
   route_label,color,text_color,stop_to_stop_generated,allowed_spatial_query,
   original_segment_id,route_id,source_shape_id,from_station_id,to_station_id,from_node_id,to_node_id,routes,length_m,geom)
  SELECT p_source,gtfs.rail_display_key(c.scope,c.group_id,c.route_type,c.segment_id),
   c.onestop_feed_id,c.chateau,c.scope,c.group_id,c.route_type,c.agency_id,
   c.route_label,c.color,c.text_color,c.stop_to_stop_generated,c.allowed_spatial_query,
   c.segment_id,c.route_id,c.source_shape_id,c.from_station_id,c.to_station_id,c.from_node_id,c.to_node_id,
   c.routes,c.length_m,ST_Transform(c.linestring,3857)
  FROM gtfs.rail_map_corridors c
  WHERE c.onestop_feed_id=src.onestop_feed_id AND c.attempt_id=src.attempt_id AND c.use_for_map;
  GET DIAGNOSTICS n=ROW_COUNT;
  INSERT INTO gtfs.rail_corridor_membership
  SELECT p_source,d.corridor_id,d.scope,d.group_id,d.route_type,d.original_segment_id,0,ST_Length(d.geom),false
  FROM gtfs.rail_display_corridors d WHERE d.source_id=p_source;
  RETURN n;
 END IF;
 DROP TABLE IF EXISTS pg_temp.rail_display_edges;
 DROP TABLE IF EXISTS pg_temp.rail_display_incidence;
 DROP TABLE IF EXISTS pg_temp.rail_display_degree;
 -- Avoid copying the heavyweight JSON membership or source-shape arrays.
 CREATE TEMP TABLE rail_display_edges ON COMMIT DROP AS
 WITH projected AS (
  SELECT c.scope,c.group_id,c.segment_id,c.route_id,c.agency_id,c.route_type,c.chateau,c.onestop_feed_id,
   c.route_label,c.color,c.text_color,c.stop_to_stop_generated,c.allowed_spatial_query,
   c.routes,c.source_shape_id,c.from_station_id,c.to_station_id,c.from_node_id,c.to_node_id,c.length_m,
   ST_Transform(c.linestring,3857) AS g
  FROM gtfs.rail_map_corridors c
  WHERE c.onestop_feed_id=src.onestop_feed_id AND c.attempt_id=src.attempt_id AND c.use_for_map
 )
 SELECT row_number() OVER (ORDER BY scope,group_id,route_type,segment_id) AS eid,
  dense_rank() OVER (ORDER BY chateau,scope,group_id,route_type,agency_id,route_label,color,text_color,
   stop_to_stop_generated,allowed_spatial_query,
   CASE WHEN scope NOT IN ('operator_map','colour_map') OR ST_Length(g)=0 THEN segment_id END) AS style,
  projected.*,ST_AsEWKB(ST_StartPoint(g)) AS a,ST_AsEWKB(ST_EndPoint(g)) AS b,
  ST_Length(g) AS measure,ST_NPoints(g) AS points,false AS used
 FROM projected;
 ALTER TABLE pg_temp.rail_display_edges ADD PRIMARY KEY(eid);
 CREATE TEMP TABLE rail_display_incidence ON COMMIT DROP AS
 SELECT style,a AS endpoint,eid FROM pg_temp.rail_display_edges
 UNION ALL SELECT style,b,eid FROM pg_temp.rail_display_edges;
 CREATE INDEX ON pg_temp.rail_display_incidence(style,endpoint);
 CREATE TEMP TABLE rail_display_degree ON COMMIT DROP AS
 SELECT style,endpoint,count(*) AS degree FROM pg_temp.rail_display_incidence GROUP BY style,endpoint;
 CREATE UNIQUE INDEX ON pg_temp.rail_display_degree(style,endpoint);
 ANALYZE pg_temp.rail_display_edges;
 ANALYZE pg_temp.rail_display_incidence;
 ANALYZE pg_temp.rail_display_degree;
 -- Terminal chains first, then cycles. Never cross branches or style boundaries.
 -- Cap each chain at 100 km/1024 vertices (an existing oversized edge is retained).
 FOR seed IN SELECT e.*,da.degree AS da,db.degree AS db
  FROM pg_temp.rail_display_edges e
  JOIN pg_temp.rail_display_degree da ON da.style=e.style AND da.endpoint=e.a
  JOIN pg_temp.rail_display_degree db ON db.style=e.style AND db.endpoint=e.b
  ORDER BY (da.degree=2 AND db.degree=2),e.eid
 LOOP
  IF (SELECT used FROM pg_temp.rail_display_edges WHERE eid=seed.eid) THEN CONTINUE; END IF;
  current_id := seed.eid;
  node := CASE WHEN seed.da=2 AND seed.db<>2 THEN seed.b ELSE seed.a END;
  total:=0; vertices:=0; parts:=ARRAY[]::geometry[]; member_ids:=ARRAY[]::bigint[];
  starts:=ARRAY[]::double precision[]; ends:=ARRAY[]::double precision[]; directions:=ARRAY[]::boolean[];
  LOOP
   SELECT * INTO STRICT edge FROM pg_temp.rail_display_edges WHERE eid=current_id;
   backwards:=edge.a<>node;
   IF cardinality(parts)>0 AND (total+edge.measure>100000 OR vertices+edge.points-1>1024
     OR edge.measure=0 OR total+edge.measure=total) THEN EXIT; END IF;
   next_total:=total+edge.measure;
   parts:=array_append(parts,CASE WHEN backwards THEN ST_Reverse(edge.g) ELSE edge.g END);
   member_ids:=array_append(member_ids,edge.eid);
   starts:=array_append(starts,total); ends:=array_append(ends,next_total);
   directions:=array_append(directions,backwards);
   vertices:=vertices+edge.points-CASE WHEN total>0 THEN 1 ELSE 0 END;
   total:=next_total;
   UPDATE pg_temp.rail_display_edges SET used=true WHERE eid=edge.eid;
   node:=CASE WHEN backwards THEN edge.a ELSE edge.b END;
   IF edge.measure=0 OR (SELECT degree FROM pg_temp.rail_display_degree d
      WHERE d.style=edge.style AND d.endpoint=node)<>2 THEN EXIT; END IF;
   SELECT i.eid INTO next_id FROM pg_temp.rail_display_incidence i
   JOIN pg_temp.rail_display_edges e USING(eid)
   WHERE i.style=edge.style AND i.endpoint=node AND NOT e.used ORDER BY i.eid LIMIT 1;
   IF NOT FOUND THEN EXIT; END IF;
   current_id:=next_id;
  END LOOP;
  display_id:=gtfs.rail_display_key(seed.scope,seed.group_id,seed.route_type,seed.segment_id);
  -- Preserve the original direction and station identifiers for a singleton.
  IF cardinality(parts)=1 THEN
   merged:=seed.g;
   directions[1]:=false;
  ELSE
   merged:=ST_MakeLine(parts);
  END IF;
  IF abs(ST_Length(merged)-total)>0.001 THEN RAISE EXCEPTION 'Rail display length mismatch: %',display_id; END IF;
  INSERT INTO gtfs.rail_display_corridors (
   source_id,corridor_id,onestop_feed_id,chateau,scope,group_id,route_type,agency_id,
   route_label,color,text_color,stop_to_stop_generated,allowed_spatial_query,
   original_segment_id,route_id,source_shape_id,from_station_id,to_station_id,from_node_id,to_node_id,routes,length_m,geom)
  VALUES(p_source,display_id,seed.onestop_feed_id,seed.chateau,seed.scope,seed.group_id,seed.route_type,
   seed.agency_id,seed.route_label,seed.color,seed.text_color,seed.stop_to_stop_generated,seed.allowed_spatial_query,
   CASE WHEN cardinality(parts)=1 THEN seed.segment_id END,
   CASE WHEN cardinality(parts)=1 THEN seed.route_id END,
   CASE WHEN cardinality(parts)=1 THEN seed.source_shape_id END,
   CASE WHEN cardinality(parts)=1 THEN seed.from_station_id END,
   CASE WHEN cardinality(parts)=1 THEN seed.to_station_id END,
   CASE WHEN cardinality(parts)=1 THEN seed.from_node_id END,
   CASE WHEN cardinality(parts)=1 THEN seed.to_node_id END,
   CASE WHEN cardinality(parts)=1 THEN seed.routes END,
   CASE WHEN cardinality(parts)=1 THEN seed.length_m ELSE ST_Length(ST_Transform(merged,4326)::geography) END,
   merged);
  INSERT INTO gtfs.rail_corridor_membership
  SELECT p_source,display_id,e.scope,e.group_id,e.route_type,e.segment_id,
   starts[u.ord::int],ends[u.ord::int],directions[u.ord::int]
  FROM unnest(member_ids) WITH ORDINALITY u(eid,ord) JOIN pg_temp.rail_display_edges e USING(eid);
  n:=n+1;
 END LOOP;
 IF EXISTS (SELECT 1 FROM pg_temp.rail_display_edges WHERE NOT used) OR
  (SELECT count(*) FROM gtfs.rail_corridor_membership WHERE source_id=p_source)
  <> (SELECT count(*) FROM pg_temp.rail_display_edges)
 THEN RAISE EXCEPTION 'Incomplete display membership for source %',p_source; END IF;
 RETURN n;
END $$;
-- Source retirement is atomic with deletion of detailed rows. Partial deletion
-- is unusual; rebuild remaining rows losslessly instead of leaving stale lines.
CREATE FUNCTION gtfs.rail_display_after_delete() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE sid integer;
BEGIN
 FOR sid IN SELECT DISTINCT s.source_id FROM old_rail_rows o JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id)
 LOOP PERFORM gtfs.rebuild_rail_display(sid,false); END LOOP;
 RETURN NULL;
END $$;
CREATE TRIGGER rail_display_after_delete AFTER DELETE ON gtfs.rail_map_corridors
 REFERENCING OLD TABLE AS old_rail_rows FOR EACH STATEMENT EXECUTE FUNCTION gtfs.rail_display_after_delete();
-- Normal Maple lifecycle updates visibility and chateau for a complete attempt.
CREATE FUNCTION gtfs.rail_display_after_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 UPDATE gtfs.rail_display_corridors d SET allowed_spatial_query=x.allowed,chateau=x.chateau
 FROM (
  SELECT m.source_id,m.corridor_id,bool_or(n.allowed_spatial_query) AS allowed,min(n.chateau) AS chateau
  FROM new_rail_rows n JOIN old_rail_rows o USING(onestop_feed_id,attempt_id,scope,group_id,route_type,segment_id)
  JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id)
  JOIN gtfs.rail_corridor_membership m ON m.source_id=s.source_id
    AND (m.scope,m.group_id,m.route_type,m.segment_id)=(n.scope,n.group_id,n.route_type,n.segment_id)
  WHERE (n.allowed_spatial_query,n.chateau) IS DISTINCT FROM (o.allowed_spatial_query,o.chateau)
  GROUP BY m.source_id,m.corridor_id
 ) x WHERE (d.source_id,d.corridor_id)=(x.source_id,x.corridor_id);
 RETURN NULL;
END $$;
CREATE TRIGGER rail_display_after_update AFTER UPDATE ON gtfs.rail_map_corridors
 REFERENCING OLD TABLE AS old_rail_rows NEW TABLE AS new_rail_rows
 FOR EACH STATEMENT EXECUTE FUNCTION gtfs.rail_display_after_update();
INSERT INTO gtfs.source_registry(onestop_feed_id,attempt_id)
SELECT DISTINCT onestop_feed_id,attempt_id FROM gtfs.rail_map_corridors
ON CONFLICT(onestop_feed_id,attempt_id) DO NOTHING;
DO $$
DECLARE sid integer;
BEGIN
 FOR sid IN SELECT DISTINCT s.source_id FROM gtfs.rail_map_corridors c
  JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id) WHERE c.use_for_map
 LOOP PERFORM gtfs.rebuild_rail_display(sid,false); END LOOP;
 IF (SELECT count(*) FROM gtfs.rail_corridor_membership)<>(SELECT count(*) FROM gtfs.rail_map_corridors WHERE use_for_map)
 THEN RAISE EXCEPTION 'Incomplete deployment backfill'; END IF;
END $$;
CREATE INDEX rail_display_z9_gix ON gtfs.rail_display_corridors USING gist(geom_z9) WHERE allowed_spatial_query;
CREATE INDEX rail_display_z11_gix ON gtfs.rail_display_corridors USING gist(geom_z11) WHERE allowed_spatial_query;
CREATE INDEX rail_display_geom_gix ON gtfs.rail_display_corridors USING gist(geom) WHERE allowed_spatial_query;
ANALYZE gtfs.rail_display_corridors;
ANALYZE gtfs.rail_corridor_membership;
DELETE FROM gtfs.tile_storage WHERE category IN (1,2,5,6);
