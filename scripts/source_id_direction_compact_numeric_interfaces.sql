-- Preserve view names, column order/types and existing ACLs.
CREATE OR REPLACE VIEW gtfs.source_direction_pattern AS
SELECT c.source_id, c.chateau, c.direction_pattern_id, c.stop_id, c.stop_sequence, c.arrival_time_since_start, c.departure_time_since_start, c.interpolated_time_since_start, s.onestop_feed_id, s.attempt_id, c.stop_headsign_idx
FROM gtfs.direction_pattern_compact c JOIN gtfs.source_registry s USING(source_id);
CREATE OR REPLACE VIEW gtfs.write_source_direction_pattern AS
SELECT c.source_id, c.chateau, c.direction_pattern_id, c.stop_id, c.stop_sequence, c.arrival_time_since_start, c.departure_time_since_start, c.interpolated_time_since_start, c.stop_headsign_idx FROM gtfs.direction_pattern_compact c;
CREATE OR REPLACE RULE write_source_direction_pattern_insert AS
ON INSERT TO gtfs.write_source_direction_pattern DO INSTEAD
INSERT INTO gtfs.direction_pattern_compact(source_id,chateau,direction_pattern_id,stop_id,stop_sequence,arrival_time_since_start,departure_time_since_start,interpolated_time_since_start,stop_headsign_idx)
VALUES(NEW.source_id,NEW.chateau,NEW.direction_pattern_id,NEW.stop_id,NEW.stop_sequence,NEW.arrival_time_since_start,NEW.departure_time_since_start,NEW.interpolated_time_since_start,NEW.stop_headsign_idx);

\ir source_id_physical_maintenance.sql
