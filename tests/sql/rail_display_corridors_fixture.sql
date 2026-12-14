-- Executed against the migrated test database; no fixture rows persist.
BEGIN;
DO $$
DECLARE sid integer; n bigint; feed text; c record;
BEGIN
 FOREACH feed IN ARRAY ARRAY['f-sncb','f-networkrail','f-trenitalia~netex','f-ez-renfeoperadora','f-u-se'] LOOP
  IF NOT gtfs.rail_display_contract_feed(feed) THEN RAISE EXCEPTION 'missing feed %',feed; END IF;
 END LOOP;
 IF gtfs.rail_display_contract_feed('unrelated') THEN RAISE EXCEPTION 'unexpected feed'; END IF;
 INSERT INTO gtfs.source_registry(onestop_feed_id,attempt_id)
 VALUES('f-networkrail','rail-display-fixture') RETURNING source_id INTO sid;
 INSERT INTO gtfs.rail_map_corridors(
  onestop_feed_id,attempt_id,chateau,scope,group_id,segment_id,agency_id,route_type,routes,
  route_label,color,text_color,from_node_id,to_node_id,length_m,linestring,
  stop_to_stop_generated,allowed_spatial_query,use_for_map)
 SELECT 'f-networkrail','rail-display-fixture','nationalrailuk','operator_map','GW',id,'GW',2,
  ARRAY[route],label,'005500','ffffff',id||'a',id||'b',1000,ST_GeomFromText(wkt,4326),false,false,true
 FROM (VALUES ('a','GW_A','GWR','LINESTRING(0 51,0.01 51)'),
              ('b','GW_B','GWR','LINESTRING(0.02 51,0.01 51)'),
              ('c','GW_C','Other label','LINESTRING(0.02 51,0.03 51)')) AS v(id,route,label,wkt);
 n:=gtfs.rebuild_rail_display(sid,false);
 IF n<>3 THEN RAISE EXCEPTION 'backfill count %',n; END IF;
 n:=gtfs.rebuild_rail_display(sid,true);
 IF n<>2 THEN RAISE EXCEPTION 'contracted count %',n; END IF;
 IF (SELECT count(*) FROM gtfs.rail_corridor_membership WHERE source_id=sid)<>3 THEN RAISE EXCEPTION 'lost members'; END IF;
 SELECT * INTO STRICT c FROM gtfs.rail_display_corridors WHERE source_id=sid AND route_label='GWR';
 IF c.routes IS NOT NULL OR c.original_segment_id IS NOT NULL OR ST_NPoints(c.geom)<>3
 THEN RAISE EXCEPTION 'incorrect display geometry/metadata'; END IF;
 IF NOT EXISTS(SELECT 1 FROM gtfs.rail_corridor_membership WHERE source_id=sid AND segment_id='b' AND reversed)
 THEN RAISE EXCEPTION 'reverse interval lost'; END IF;
 IF EXISTS(
  SELECT 1 FROM gtfs.rail_corridor_membership m JOIN gtfs.rail_display_corridors d USING(source_id,corridor_id)
  JOIN gtfs.rail_map_corridors r ON r.onestop_feed_id='f-networkrail' AND r.attempt_id='rail-display-fixture'
   AND (r.scope,r.group_id,r.route_type,r.segment_id)=(m.scope,m.group_id,m.route_type,m.segment_id)
  WHERE m.source_id=sid AND ST_HausdorffDistance(
    ST_LineSubstring(d.geom,m.start_m/ST_Length(d.geom),least(1.0,m.end_m/ST_Length(d.geom))),
    ST_Transform(r.linestring,3857))>0.001
 ) THEN RAISE EXCEPTION 'member geometry differs'; END IF;
 UPDATE gtfs.rail_map_corridors SET allowed_spatial_query=true,chateau='fixture-new'
 WHERE onestop_feed_id='f-networkrail' AND attempt_id='rail-display-fixture';
 IF (SELECT count(*) FROM gtfs.rail_display_corridors WHERE source_id=sid AND allowed_spatial_query AND chateau='fixture-new')<>2
 THEN RAISE EXCEPTION 'lifecycle update failed'; END IF;
 DELETE FROM gtfs.rail_map_corridors WHERE onestop_feed_id='f-networkrail' AND attempt_id='rail-display-fixture';
 IF EXISTS(SELECT 1 FROM gtfs.rail_display_corridors WHERE source_id=sid) OR
    EXISTS(SELECT 1 FROM gtfs.rail_corridor_membership WHERE source_id=sid)
 THEN RAISE EXCEPTION 'cleanup failed'; END IF;
END $$;
ROLLBACK;
