//! Database-independent ingest entrypoint. The normal Atlas/SQL ingestion
//! remains available during migration; native disk imports never initialize
//! the PostgreSQL pool, SQL source registry, or Elasticsearch.
use crate::{
    gtfs_handlers::{colour_correction, shape_colour_calculator::shape_to_colour},
    gtfs_ingestion_sequence::shapes_into_postgres::build_shape,
    gtfs_process::{prepare_schedule, read_normalized_gtfs},
    shapes_reader::MmapShapeReader,
};
use catenary::{
    enum_to_int::route_type_to_int,
    maple_store::disk::DiskStore,
    maple_syrup::{self, pattern_id::encode_pattern_id},
    models::Shape,
};
use postgis_diesel::types::{LineString, Point};
use std::{collections::BTreeMap, error::Error, io, path::Path};

pub async fn run(
    store: &Path,
    input: &Path,
    feed: &str,
    chateau: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    import_feed(store, input, feed, chateau, None, false).await?;
    Ok(())
}

/// Shared manual and scheduled ingestion. The content receipt is committed
/// atomically with the immutable generation, never on unsuccessful import.
pub async fn import_feed(
    store: &Path,
    input: &Path,
    feed: &str,
    chateau: &str,
    receipt: Option<(String, String)>,
    force: bool,
) -> Result<Option<catenary::maple_store::disk::DiskAttempt>, Box<dyn Error + Send + Sync>> {
    let store = DiskStore::open(store)?;
    let mut import = store.begin(feed, chateau)?;
    if let Some((digest, version)) = receipt {
        if import.set_download(digest, version)? && !force {
            return Ok(None);
        }
    }
    import.copy_gtfs(input)?;
    let path = import.working_dir().to_path_buf();
    let attempt = import.attempt().to_owned();
    let working = path.to_str().ok_or_else(|| io::Error::other("non-UTF8 native Maple working directory"))?;
    let mut gtfs = read_normalized_gtfs(working, feed, chateau).await?;
    let shape_prefix = prepare_schedule(&mut gtfs, feed, chateau);
    let reduction = maple_syrup::reduce(&gtfs, feed)?;
    let colors = shape_to_colour(feed, &gtfs);
    // The reduction and colors own all trip information. Release trips before
    // building indexes and streaming shape geometry from the working copy.
    gtfs.trips.clear();
    gtfs.trips.shrink_to_fit();
    let shape_file = path.join("shapes.txt");
    let raw = if shape_file.is_file() {
        Some(MmapShapeReader::with_prefix(shape_file, &shape_prefix)?)
    } else { None };

    // Store only keys and direction references in RAM. Geometry is loaded
    // and encoded one shape at a time, including synthesized stop shapes.
    let mut keys = BTreeMap::new();
    if let Some(reader) = &raw {
        for key in reader.shape_ids() {
            keys.insert(key.to_owned(), None);
        }
    }
    for (&id, direction) in &reduction.direction_patterns {
        if direction.gtfs_shape_id.is_none() {
            keys.entry(encode_pattern_id(id)).or_insert(Some(direction));
        }
    }
    let shapes = keys.into_iter().filter_map(|(key, direction)| {
        if let Some(d) = direction {
            let route = gtfs.routes.get(d.route_id.as_str())?;
            let points: Vec<_> = d.stop_sequence.iter()
                .filter_map(|id| gtfs.stops.get(id.as_str()))
                .filter_map(|stop| stop.longitude.zip(stop.latitude))
                .filter(|(lon, lat)| !(lon.abs() < 1.0 && lat.abs() < 1.0))
                .map(|(x, y)| Point { x, y, srid: Some(4326) }).collect();
            if points.len() < 2 { return None; }
            let (bg, fg) = colour_correction::corrected_route_colours(feed, &gtfs, route);
            return Some(Ok(Shape {
                onestop_feed_id: feed.to_owned(), attempt_id: attempt.clone(), chateau: chateau.to_owned(),
                shape_id: key, linestring: LineString { srid: Some(4326), points },
                color: Some(format!("{:02x}{:02x}{:02x}", bg.r, bg.g, bg.b)),
                text_color: Some(format!("{:02x}{:02x}{:02x}", fg.r, fg.g, fg.b)),
                routes: Some(vec![Some(catenary::route_id_transform(feed, route.id.to_string()))]),
                route_type: route_type_to_int(&route.route_type),
                route_label: Some(route.short_name.clone().or_else(|| route.long_name.clone()).unwrap_or_else(|| route.id.clone())),
                route_label_translations: None, allowed_spatial_query: true,
                stop_to_stop_generated: Some(true), rail_segmented: false,
            }));
        }
        let points = match raw.as_ref()?.try_get_shape(&key) {
            Ok(Some(points)) => points,
            Ok(None) => return Some(Err(io::Error::other(format!("could not read native shape {key}")))),
            Err(error) => return Some(Err(error)),
        };
        build_shape(
            &gtfs, &colors.shape_to_color_lookup, &colors.shape_to_text_color_lookup,
            feed, chateau, &attempt, &colors.shape_id_to_route_ids_lookup, &key, points,
        ).map(|mut shape| {
            shape.allowed_spatial_query = shape.routes.as_ref().is_some_and(|r| r.iter().flatten().any(|id| !id.is_empty()));
            Ok(shape)
        })
    });

    let published = import.publish(&gtfs, &reduction, shapes)?;
    println!("{}", serde_json::to_string_pretty(&published)?);
    Ok(Some(published))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn write_fixture(input: &Path) {
        fs::create_dir_all(input).unwrap();
        let today = jiff::tz::Offset::UTC.to_datetime(jiff::Timestamp::now()).date();
        let start = today.checked_sub(jiff::Span::new().days(1)).unwrap().to_string().replace('-', "");
        let end = today.checked_add(jiff::Span::new().days(14)).unwrap().to_string().replace('-', "");
        let calendar = format!("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nWD,1,1,1,1,1,1,1,{start},{end}\n");
        for (name, content) in [
            ("agency.txt", "agency_id,agency_name,agency_url,agency_timezone\nA,Test Agency,https://example.com,Etc/UTC\n"),
            ("routes.txt", "route_id,agency_id,route_short_name,route_long_name,route_type\nR,A,1,Fixture Route,3\n"),
            ("stops.txt", "stop_id,stop_name,stop_lat,stop_lon\nS1,First,34.1,-118.1\nS2,Middle,34.2,-118.1\nS3,Last,34.3,-118.1\n"),
            ("trips.txt", "route_id,service_id,trip_id,shape_id,trip_headsign,block_id\nR,WD,T,SH,Last,BLOCK_NATIVE\n"),
            ("stop_times.txt", "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT,08:00:00,08:00:00,S1,1\nT,08:10:00,08:11:00,S2,2\nT,08:20:00,08:20:00,S3,3\n"),
            ("shapes.txt", "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nSH,34.1,-118.1,1\nSH,34.2,-118.1,2\nSH,34.3,-118.1,3\n"),
            ("calendar.txt", calendar.as_str()),
            ("transfers.txt", "from_stop_id,to_stop_id,transfer_type,min_transfer_time\nS1,S2,2,90\n"),
        ] {
            fs::write(input.join(name), content).unwrap();
        }
    }

    // This fixture requires neither DATABASE_URL nor catenaryconfig.toml. It
    // exercises the actual Maple preprocessing, reduction, disk publication,
    // indexed reads, generation retention and corruption detection.
    #[tokio::test]
    async fn direct_native_ingest_and_corruption_fallback_boundary() {
        let root = std::env::temp_dir().join(format!("maple-native-{}", uuid::Uuid::new_v4()));
        let input = root.join("fixture");
        let storage = root.join("store");
        write_fixture(&input);
        let feed = "f-native-test-fixture";
        let chateau = "native-test-fixture";
        run(&storage, &input, feed, chateau).await.unwrap();
        let store = DiskStore::open(&storage).unwrap();
        let entries = store.attempts(feed).unwrap();
        assert_eq!(entries.len(), 1);
        let first = &entries[0];
        let generation = store.open_attempt(feed, &first.attempt).unwrap();
        let trips = generation.trips_by_id(&["T"]).unwrap();
        assert_eq!(trips.len(), 1);
        assert_eq!(trips[0].start_time, 8 * 3600);
        let pattern = trips[0].itinerary_pattern_id.clone();
        assert_eq!(generation.trips_by_pattern(&[&pattern]).unwrap().len(), 1);
        assert_eq!(generation.pattern_rows(std::slice::from_ref(&pattern)).unwrap().len(), 3);
        let mut covered = 0;
        generation.visit_coverage_patterns(&std::collections::HashSet::from([pattern.clone()]), |meta, route, direction, _, rows| {
            assert_eq!(meta.itinerary_pattern_id, pattern);
            assert!(route.get("route_type").and_then(|x| x.as_i64()).is_some());
            assert!(direction.is_some());
            assert_eq!(rows.len(), 3);
            covered += 1;
            Ok(())
        }).unwrap();
        assert_eq!(covered, 1);
        let mut matching = Vec::new();
        generation.search_metadata("stops", "S2", 100, |id,_| { matching.push(id.to_owned()); Ok(()) }).unwrap();
        assert!(matching.contains(&"S2".to_owned()));
        assert_eq!(generation.stop_rows(&["S2".to_owned()]).unwrap().len(), 1);
        assert!(generation.metadata("stops", "S2").unwrap().is_some());
        assert!(generation.metadata("routes", "R").unwrap().is_some());
        assert!(generation.calendar(trips[0].service_id.as_str()).unwrap().is_some()
            || !generation.calendar_exceptions(trips[0].service_id.as_str()).unwrap().is_empty());
        let mut shapes = 0;
        generation.visit_shapes(catenary::maple_store::Bounds::new(-119.0, 33.0, -117.0, 35.0).unwrap(), |_| {
            shapes += 1;
            Ok(())
        }).unwrap();
        assert_eq!(shapes, 1);
        use catenary::maple_store::native_tiles::{generation_tile, TileKind};
        use catenary::map_layer_category::MapLayerCategory as Mode;
        let z=10; let n=1024.;
        let x=(((-118.1_f64+180.)/360.)*n).floor() as u32;
        let y=((1.-34.2_f64.to_radians().tan().asinh()/std::f64::consts::PI)*n/2.).floor() as u32;
        assert!(!generation_tile(&generation,TileKind::Stops(Mode::Bus),z,x,y).unwrap().is_empty());
        assert!(!generation_tile(&generation,TileKind::Shapes(Mode::Bus),z,x,y).unwrap().is_empty());
        assert!(generation_tile(&generation,TileKind::Shapes(Mode::Rail),z,x,y).unwrap().is_empty());
        assert!(generation_tile(&generation,TileKind::Shapes(Mode::Bus),z,0,0).unwrap().is_empty());

        let mut count = 0;
        generation.visit_stops(catenary::maple_store::Bounds::new(-119.0, 33.0, -117.0, 35.0).unwrap(), |_| {
            count += 1;
            Ok(())
        }).unwrap();
        assert_eq!(count, 3);
        assert_eq!(generation.transfers_from("S1").unwrap()[0]["min_transfer_time"], "90");
        assert_eq!(store.owners(feed).unwrap().len(), 1);
        // An unsuccessful import must not replace a valid generation.
        let missing = root.join("missing");
        fs::create_dir(&missing).unwrap();
        assert!(run(&storage, &missing, feed, chateau).await.is_err());
        assert_eq!(store.attempts(feed).unwrap(), entries);
        // New successful attempts are retained separately, even if trip IDs
        // recur. Source identity is UUID-based, not a PostgreSQL integer.
        let receipt = ("test-digest".to_owned(), "20".to_owned());
        assert!(import_feed(&storage, &input, feed, chateau, Some(receipt.clone()), false).await.unwrap().is_some());
        assert!(import_feed(&storage, &input, feed, chateau, Some(receipt), false).await.unwrap().is_none());
        let both = store.attempts(feed).unwrap();
        assert_eq!(both.len(), 2);
        assert_ne!(both[0].attempt, both[1].attempt);
        assert!(store.open_attempt(feed, &first.attempt).is_ok());
        let owners = store.owners(feed).unwrap();
        assert_eq!(owners.len(), 1);
        assert_eq!(owners[0].attempt, both[1]);
        // Replica publication includes the entire catalog and all verified
        // objects, never a partially copied active generation.
        let replica = DiskStore::open(&root.join("replica")).unwrap();
        assert_eq!(store.replicate_feed(&replica, feed).unwrap(), both);
        assert_eq!(replica.owners(feed).unwrap(), owners);
        assert_eq!(replica.open_attempt(feed, &both[1].attempt).unwrap().trips_by_id(&["T"]).unwrap().len(), 1);

        let path = storage.join("native-v1")
            .join(blake3::hash(feed.as_bytes()).to_hex().as_str())
            .join(blake3::hash(first.attempt.as_bytes()).to_hex().as_str())
            .join("trips.bin");
        let mut raw = fs::read(&path).unwrap();
        raw[0] ^= 1;
        fs::write(path, raw).unwrap();
        assert!(store.open_attempt(feed, &first.attempt).is_err());
        let other = both.iter().find(|a| a.attempt != first.attempt).unwrap();
        assert!(store.open_attempt(feed, &other.attempt).is_ok());
        fs::remove_dir_all(root).unwrap();
    }
    /// Requires a migrated database with an existing SQL feed. Environment
    /// variables are provided by integration CI, not changed in parallel tests.
    #[tokio::test]
    async fn mixed_native_and_sql_readers() {
        use diesel::prelude::*;
        use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
        use catenary::{maple_store, schema::gtfs::trips_compressed as trips};
        let Ok(chateau) = std::env::var("MAPLE_MIXED_TEST_CHATEAU") else { return; };
        let storage = std::path::PathBuf::from(std::env::var("MAPLE_DISK_DIR").unwrap());
        let input = storage.join("mixed-test-input");
        write_fixture(&input);
        run(&storage, &input, "f-native-test-fixture", &chateau).await.unwrap();
        let mut conn = AsyncPgConnection::establish(&std::env::var("DATABASE_URL").unwrap()).await.unwrap();
        let sql_trip = trips::table.filter(trips::chateau.eq(&chateau))
            .filter(trips::trip_id.ne("T")).select(trips::trip_id)
            .first::<String>(&mut conn).await.unwrap();
        let found = maple_store::load_trips_by_id(&mut conn, &chateau, &[sql_trip.as_str(), "T"]).await.unwrap();
        assert!(found.iter().any(|t| t.trip_id == sql_trip));
        let fixture = found.iter().filter(|t| t.trip_id == "T").collect::<Vec<_>>();
        assert_eq!(fixture.len(), 1);
        assert_eq!(fixture[0].start_time, 8 * 3600);
        assert!(maple_store::load_trips_by_block(&mut conn,&chateau,"BLOCK_NATIVE").await.unwrap().iter().any(|t|t.trip_id=="T"));
        assert!(maple_store::discovery::all_agencies(&mut conn,Some(&chateau)).await.unwrap().iter().any(|a|a.static_onestop_id=="f-native-test-fixture"));
        assert_eq!(maple_store::discovery::native_feed_attempts(&mut conn,"f-native-test-fixture").await.unwrap().len(),1);

        // No SQL GTFS metadata rows exist for the native fixture. A mixed
        // reader must nevertheless include the native route and station.
        let routes = maple_store::discovery::all_routes(&mut conn, &chateau).await.unwrap();
        assert!(routes.iter().any(|r| r.onestop_feed_id != "f-native-test-fixture"));
        assert!(routes.iter().any(|r| r.onestop_feed_id == "f-native-test-fixture" && r.route_id == "R"));
        let stops = maple_store::discovery::stops(&mut conn, &chateau, ["S2"]).await.unwrap();
        assert!(stops.iter().any(|s| s.onestop_feed_id == "f-native-test-fixture" && s.routes.contains(&Some("R".into()))));
        let nearby = maple_store::discovery::nearby_stops(&mut conn, -118.1, 34.2, 0.01).await.unwrap();
        assert!(nearby.iter().any(|s| s.onestop_feed_id == "f-native-test-fixture" && s.gtfs_id == "S2"));
        let directions = maple_store::discovery::route_directions(&mut conn, &chateau, "R").await.unwrap();
        let ids: Vec<_> = directions.iter().filter(|d| d.onestop_feed_id == "f-native-test-fixture").map(|d| d.direction_pattern_id.clone()).collect();
        assert!(!ids.is_empty());
        assert!(maple_store::discovery::direction_rows(&mut conn, &chateau, &ids).await.unwrap()
            .iter().any(|r| r.onestop_feed_id == "f-native-test-fixture" && r.stop_id.as_str() == "S2"));
        assert!(maple_store::discovery::native_search(&mut conn, "stops", "S2").await.unwrap()
            .contains(&(chateau.clone(), "S2".to_owned())));
        let store = DiskStore::open_reader(&storage).unwrap();
        let attempt = store.attempts("f-native-test-fixture").unwrap().pop().unwrap();
        let generation = store.open_attempt(&attempt.feed, &attempt.attempt).unwrap();
        let mut shape_ids = Vec::new();
        generation.shapes(|shape| { shape_ids.push(shape.shape_id); Ok(()) }).unwrap();
        assert!(!shape_ids.is_empty());
        use catenary::maple_store::native_tiles::{merge_native, TileKind};
        use catenary::map_layer_category::MapLayerCategory as Mode;
        let sqlpool=sqlx::PgPool::connect(&std::env::var("DATABASE_URL").unwrap()).await.unwrap();
        let sql:Vec<u8>=sqlx::query_scalar("SELECT ST_AsMVT(q,'data',4096,'geom') FROM (SELECT 'SQL fixture'::text AS name, ST_SetSRID(ST_MakePoint(2048,2048),3857) AS geom) q").fetch_one(&sqlpool).await.unwrap();
        let x=(((-118.1_f64+180.)/360.)*1024.).floor() as u32;
        let y=((1.-34.2_f64.to_radians().tan().asinh()/std::f64::consts::PI)*512.).floor() as u32;
        let merged=merge_native(&sqlpool,sql.clone(),TileKind::Stops(Mode::Bus),10,x,y).await.unwrap();
        assert_ne!(merged,sql);
        assert!(merged.windows("SQL fixture".len()).any(|v|v==b"SQL fixture"));
        assert!(merged.windows("f-native-test-fixture".len()).any(|v|v==b"f-native-test-fixture"));

        let shapes = maple_store::load_shapes(&mut conn, &chateau, &shape_ids).await.unwrap();
        assert!(shapes.iter().any(|s| s.onestop_feed_id == "f-native-test-fixture"));
        let calendar = maple_store::load_calendars(&mut conn, &chateau, &[fixture[0].service_id.as_str()]).await.unwrap();
        let dates = maple_store::load_calendar_dates(&mut conn, &chateau, &[fixture[0].service_id.as_str()], None).await.unwrap();
        assert!(calendar.iter().any(|c| c.onestop_feed_id == "f-native-test-fixture")
            || dates.iter().any(|d| d.onestop_feed_id == "f-native-test-fixture"));
    }

    #[tokio::test]
    async fn retire_and_restore_sql_trips_in_disposable_database() {
        use catenary::{maple_store, schema::gtfs::trips_compressed as trips};
        use diesel::prelude::*;
        use diesel_async::RunQueryDsl;
        let Ok(feed)=std::env::var("MAPLE_RETIREMENT_TEST_FEED") else { return; };
        assert_eq!(std::env::var("MAPLE_RETIREMENT_DISPOSABLE_DATABASE").as_deref(),Ok("YES"));
        let backup=std::path::PathBuf::from(std::env::var("MAPLE_RETIREMENT_TEST_BACKUP").unwrap());
        let chateau=std::env::var("MAPLE_MIXED_TEST_CHATEAU").unwrap();
        let mut conn=crate::feed_lock::acquire(&feed).await.unwrap();
        let before=trips::table.filter(trips::chateau.eq(&chateau)).count().get_result::<i64>(&mut conn).await.unwrap();
        let plan=maple_store::retirement::plan(&mut conn,&feed,&backup).await.unwrap();
        let json=serde_json::to_value(&plan).unwrap();
        let first=&json["attempts"][0];
        let source_id=first["source_id"].as_i64().unwrap() as i32;
        let attempt=first["attempt"].as_str().unwrap();
        let trip=trips::table.filter(trips::source_id.eq(source_id)).select(trips::trip_id).first::<String>(&mut conn).await.unwrap();
        let unrelated_before=trips::table.filter(trips::chateau.ne(&chateau)).count().get_result::<i64>(&mut conn).await.unwrap();
        let digest=plan.digest().unwrap();
        let missing=serde_json::from_value(serde_json::json!({"plan_digest":digest,"readers":{}})).unwrap();
        assert!(maple_store::retirement::apply(&mut conn,&feed,&backup,&digest,missing).await.is_err());
        assert_eq!(trips::table.filter(trips::chateau.eq(&chateau)).count().get_result::<i64>(&mut conn).await.unwrap(),before);
        let evidence=serde_json::from_value(serde_json::json!({"plan_digest":digest,"readers":{
           "aspen":"fixture","birch":"fixture","gentian":"fixture","spruce":"fixture","edelweiss":"fixture","alpenrose":"fixture","globeflower":"fixture","maple":"fixture"}})).unwrap();
        let applied=maple_store::retirement::apply(&mut conn,&feed,&backup,&digest,evidence).await.unwrap();
        assert_eq!(applied,plan);
        let after=trips::table.filter(trips::chateau.eq(&chateau)).count().get_result::<i64>(&mut conn).await.unwrap();
        assert!(after<before);
        assert!(maple_store::load_trips_by_id(&mut conn,&chateau,&[trip.as_str()]).await.unwrap().iter().any(|t|t.trip_id==trip));
        assert_eq!(trips::table.filter(trips::chateau.ne(&chateau)).count().get_result::<i64>(&mut conn).await.unwrap(),unrelated_before);
        // Losing the retired manifest must fail closed, never silently return
        // the (now empty) SQL result. Restore the file before any assertion.
        let manifest=std::path::PathBuf::from(std::env::var("MAPLE_SNAPSHOT_DIR").unwrap())
            .join(blake3::hash(feed.as_bytes()).to_hex().as_str())
            .join(blake3::hash(attempt.as_bytes()).to_hex().as_str()).join("manifest.json");
        let missing=manifest.with_extension("test-unavailable");
        std::fs::rename(&manifest,&missing).unwrap();
        let lookup=maple_store::load_trips_by_id(&mut conn,&chateau,&[trip.as_str()]).await;
        std::fs::rename(&missing,&manifest).unwrap();
        assert!(lookup.is_err());
        let count=maple_store::retirement::restore(&mut conn,&feed).await.unwrap();
        assert_eq!(count as i64,before-after);
        assert_eq!(trips::table.filter(trips::chateau.eq(&chateau)).count().get_result::<i64>(&mut conn).await.unwrap(),before);
    }

}
