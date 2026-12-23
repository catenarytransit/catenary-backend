// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use crate::gtfs_handlers::pfaedle::{profiles, run};
use catenary::schedule_filtering::include_only_route_types;
use gtfs_rapide::Gtfs;
use itertools::Itertools;
use rgb::Rgb;
use std::collections::HashMap;
use std::error::Error;

pub(super) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    match feed_id {
        "f-catalina~express" => {
            run(path, &profiles::CATALINA_FERRY_BROSI_REPLACE).await?;
        }
        "f-dqc-virginiarailwayexpress" => {
            let stops_txt_path = format!("{}/stops.txt", path);

            //current headers
            //stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station,stop_timezone

            // new headers
            // stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station,stop_timezone,platform_code

            // algorithm: for any station that has a parent_station, write the name of the parent station as the name, and move the original name to platform_code

            let stops_txt = std::fs::read_to_string(&stops_txt_path)?;
            let mut reader = csv::Reader::from_reader(stops_txt.as_bytes());

            // Collect all records first
            #[derive(Debug, Clone)]
            struct StopRecord {
                stop_id: String,
                stop_code: String,
                stop_name: String,
                stop_desc: String,
                stop_lat: String,
                stop_lon: String,
                zone_id: String,
                stop_url: String,
                location_type: String,
                parent_station: String,
                stop_timezone: String,
            }

            let mut stops: Vec<StopRecord> = Vec::new();

            for result in reader.records() {
                let record = result?;
                stops.push(StopRecord {
                    stop_id: record.get(0).unwrap_or("").to_string(),
                    stop_code: record.get(1).unwrap_or("").to_string(),
                    stop_name: record.get(2).unwrap_or("").to_string(),
                    stop_desc: record.get(3).unwrap_or("").to_string(),
                    stop_lat: record.get(4).unwrap_or("").to_string(),
                    stop_lon: record.get(5).unwrap_or("").to_string(),
                    zone_id: record.get(6).unwrap_or("").to_string(),
                    stop_url: record.get(7).unwrap_or("").to_string(),
                    location_type: record.get(8).unwrap_or("").to_string(),
                    parent_station: record.get(9).unwrap_or("").to_string(),
                    stop_timezone: record.get(10).unwrap_or("").to_string(),
                });
            }

            // Build a map from stop_id to stop_name for parent station lookups
            let stop_name_by_id: HashMap<String, String> = stops
                .iter()
                .map(|s| (s.stop_id.clone(), s.stop_name.clone()))
                .collect();

            // Rewrite the file with the new platform_code column
            let mut output = String::new();
            output.push_str("stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station,stop_timezone,platform_code\n");

            for stop in &stops {
                let (display_name, platform_code) = if !stop.parent_station.is_empty() {
                    let parent_name = stop_name_by_id
                        .get(&stop.parent_station)
                        .cloned()
                        .unwrap_or_else(|| stop.stop_name.clone());
                    (parent_name, stop.stop_name.clone())
                } else {
                    (stop.stop_name.clone(), String::new())
                };

                fn csv_escape(s: &str) -> String {
                    if s.contains(',') || s.contains('"') || s.contains('\n') {
                        format!("\"{}\"", s.replace('"', "\"\""))
                    } else {
                        s.to_string()
                    }
                }

                output.push_str(&format!(
                    "{},{},{},{},{},{},{},{},{},{},{},{}\n",
                    csv_escape(&stop.stop_id),
                    csv_escape(&stop.stop_code),
                    csv_escape(&display_name),
                    csv_escape(&stop.stop_desc),
                    csv_escape(&stop.stop_lat),
                    csv_escape(&stop.stop_lon),
                    csv_escape(&stop.zone_id),
                    csv_escape(&stop.stop_url),
                    csv_escape(&stop.location_type),
                    csv_escape(&stop.parent_station),
                    csv_escape(&stop.stop_timezone),
                    csv_escape(&platform_code),
                ));
            }

            std::fs::write(&stops_txt_path, output)?;

            run(path, &profiles::NORTH_AMERICA_RAIL_RS_REPLACE).await?;
        }
        "f-dq-mtamaryland~subwaylink" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RS_REPLACE).await?;
        }
        "f-dr5-nj~transit~rail" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RS_REPLACE).await?;
        }
        "f-dq-mtamaryland~marc" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RS_REPLACE).await?;
        }
        "f-sf~bay~area~rg" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RAIL_METRO_RS_REPLACE).await?;
        }
        "f-northern~indiana~commuter~transportation~district"
        | "f-dp3-metra"
        | "f-dr5-mtanyclirr"
        | "f-dr7-mtanyc~metro~north" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RS_REPLACE).await?;
        }
        "f-dr5r-path~nj~us" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RS_REPLACE).await?;
        }
        "f-amtrak~gold~runner" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RAIL_RS_REPLACE).await?;
        }
        "f-chicago~ohare~ats" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_BROSI_KEEP).await?;
        }
        "f-dp3-cta" => {
            run(path, &profiles::ILLINOIS_CTA_METRO_RS_REPLACE).await?;
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn normalize_gtfs(feed_id: &str, gtfs: Gtfs) -> Gtfs {
    match feed_id {
        "f-dr5-nj~transit~rail~no~realtime" => {
            let route_types = vec![gtfs_rapide::RouteType::Tramway];

            let gtfs = include_only_route_types(gtfs, route_types, true);

            println!("Filtered NJ Light Rail");
            gtfs.print_stats();
            gtfs
        }
        "f-dr5-nj~transit~bus" => {
            let route_types = vec![gtfs_rapide::RouteType::Bus];

            let gtfs = include_only_route_types(gtfs, route_types, true);

            let mut gtfs = gtfs;

            let route_ids_to_delete = vec!["HBLR", "NLR", "PRIB", "RvLN"];

            gtfs.routes
                .retain(|route_id, _| !route_ids_to_delete.contains(&route_id.as_str()));

            gtfs.trips
                .retain(|trip_id, trip| !route_ids_to_delete.contains(&trip.route_id.as_str()));

            println!("Filtered NJ Light Rail Out");
            gtfs.print_stats();
            gtfs
        }
        "f-dr4-septa~rail" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                // Trip ID uses "[route][train number]_[yyyymmdd]_[unknown]" format
                // Example: CYN1052_20260105_SID185785
                let trip_id_split: Vec<&str> = trip.id.split('_').collect();

                let first_component = trip_id_split[0];

                if first_component.chars().count() < 4 {
                    continue;
                }

                let trip_short_name: String = first_component.chars().skip(3).collect();

                trip.trip_short_name = Some(trip_short_name.to_string());
            }
            gtfs
        }
        "f-dp3-metra" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                // Trip ID uses "[route ID]_[route mini-ID][train number]_[version numeric]_[version alphabetic]" format
                // Examples:
                // UP-W_UW50_V2_C
                // BNSF_BN1258_V2_C
                // SWS_SW809_V2_C
                // RI_RI413_V8_C
                // ME_ME621_V2_C
                // ME_ME321_V7_C
                // SWS_SW809_V2_C
                // HC_HC915_V1_C
                // MD-W_MW2217_V1_C
                // UP-NW_UNW648_V2_B
                // UP-N_UN327_V2_B

                let mini_and_number = match trip.id.split('_').nth(1) {
                    Some(x) => x,
                    None => continue, // malformed
                };

                let mut best_prefix: Option<&str> = None;

                for &prefix in METRA_MINI_IDS {
                    if mini_and_number.starts_with(prefix) {
                        best_prefix = match best_prefix {
                            None => Some(prefix),
                            Some(prev) if prefix.len() > prev.len() => Some(prefix),
                            Some(prev) => Some(prev),
                        };
                    }
                }

                if let Some(prefix) = best_prefix {
                    if let Some(rest) = mini_and_number.strip_prefix(prefix) {
                        trip.trip_short_name = Some(rest.to_string());
                    }
                }
            }
            gtfs
        }
        "f-northern~indiana~commuter~transportation~district" => {
            let mut gtfs = gtfs;

            if let Some(south_shore) = gtfs.routes.get_mut("so_shore") {
                south_shore.short_name = Some(String::from("SSL Lakeshore"));
                south_shore.long_name = Some(String::from("South Shore Line – Lakeshore Corridor"));
            }

            if let Some(south_shore) = gtfs.routes.get_mut("mo_co") {
                south_shore.short_name = Some(String::from("SSL Monon"));
                south_shore.long_name = Some(String::from("South Shore Line – Monon Corridor"));
            }

            for trip in gtfs.trips.values_mut() {
                trip.trip_short_name = Some(trip.id.clone());
            }

            gtfs
        }
        "f-dp1h-champaignurbanamasstransitdistrict" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                // Borrow route.id as a string slice (&str) instead of moving ownership
                let s = route.id.as_str();

                // Step 1: insert a space before each "HOPPER" (skip if one is already there)
                let mut spaced = String::with_capacity(s.len() + 4);
                let mut rest = s;
                while let Some(pos) = rest.find("HOPPER") {
                    spaced.push_str(&rest[..pos]);
                    if !spaced.is_empty() && !spaced.ends_with(' ') {
                        spaced.push(' ');
                    }
                    spaced.push_str("HOPPER");
                    rest = &rest[pos + "HOPPER".len()..];
                }
                spaced.push_str(rest);

                // Step 2: title-case each whitespace-separated word
                route.long_name = Some(
                    spaced
                        .split_whitespace()
                        .map(|word| {
                            let mut chars = word.chars();
                            match chars.next() {
                                Some(first) => {
                                    format!(
                                        "{}{}",
                                        first.to_uppercase().collect::<String>(),
                                        chars.as_str().to_lowercase()
                                    )
                                }
                                None => String::new(),
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(" "),
                );

                // Step 3: Add important keywords to route short name safely
                if s.contains("HOPPER") || s.contains("LIMITED") {
                    if let Some(mut short_name) = route.short_name.clone() {
                        if s.contains("HOPPER") {
                            short_name.push_str(" Hopper");
                        }
                        if s.contains("LIMITED") {
                            short_name.push_str(" Limited");
                        }
                        route.short_name = Some(short_name);
                    }
                }
            }

            for trip in gtfs.trips.values_mut() {
                if trip.trip_short_name.as_deref() == Some("Hopper") {
                    trip.trip_short_name = None;
                }
            }
            gtfs
        }
        "f-sf~bay~area~rg" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                if trip.route_id == "CE:ACE" || trip.route_id == "AM:CC" {
                    // remove stop headsigns
                    for stoptime in trip.stop_times.iter_mut() {
                        stoptime.stop_headsign = None;
                    }

                    // Trip ID uses "[operator]:[train number]" format
                    // Example: AM:521, CE:ACE01
                    let trip_id_split: Vec<&str> = trip.id.split(':').collect();

                    let trip_short_name = trip_id_split[trip_id_split.len() - 1];

                    trip.trip_short_name = Some(trip_short_name.to_string());

                    // forces headsign recomputation downstream in Maple
                    trip.trip_headsign = None;
                }
            }

            for route in gtfs.routes.values_mut() {
                if route.id.starts_with("CM:") {
                    //fix route type for commute.org, incorrectly marked as route type 2 (Metro)
                    route.route_type = gtfs_rapide::RouteType::Bus;
                }
            }

            gtfs
        }
        "f-dq-mtamaryland~marc" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                if let Some(long_name) = route.long_name.as_deref() {
                    match long_name {
                        "PENN - WASHINGTON" => {
                            route.short_name = Some("Penn".to_string());
                            route.long_name = Some("MARC Penn Line".to_string());
                            route.color = Some(Rgb {
                                r: 0xC6,
                                g: 0x21,
                                b: 0x41,
                            });
                        }
                        "CAMDEN - WASHINGTON" => {
                            route.short_name = Some("Camden".to_string());
                            route.long_name = Some("MARC Camden Line".to_string());
                            route.color = Some(Rgb {
                                r: 0xEF,
                                g: 0x5B,
                                b: 0x2A,
                            });
                        }
                        "BRUNSWICK - WASHINGTON" => {
                            route.short_name = Some("Brunswick".to_string());
                            route.long_name = Some("MARC Brunswick Line".to_string());
                            route.color = Some(Rgb {
                                r: 0xEF,
                                g: 0xAC,
                                b: 0x1F,
                            });
                        }
                        _ => {}
                    }
                }
            }

            gtfs
        }
        "f-amtrak~gold~runner" => {
            let mut gtfs = gtfs;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                let last_st = trip.stop_times.last();

                if let Some(last_st) = last_st {
                    trip.trip_headsign = Some(last_st.stop.name.as_ref().unwrap().clone());
                }

                for stoptime in trip.stop_times.iter_mut() {
                    stoptime.stop_headsign = None;
                }
            }

            gtfs
        }
        "f-los~angeles~international~airport~shuttle" => {
            let mut gtfs = gtfs;

            gtfs.routes.iter_mut().for_each(|(route_id, route)| {
                route.long_name = route.long_name.as_ref().map(|x| {
                    x.replace("Metro Connector GL", "Metro Connector C")
                        .to_string()
                });
            });

            gtfs
        }
        //"f-gtfs~de" => crate::gtfs_handlers::gtfs_de_cleanup::gtfs_de_cleanup(gtfs),
        "f-lax~flyaway" => {
            let mut gtfs = gtfs;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                for stop_time in trip.stop_times.iter_mut() {
                    stop_time.stop_headsign = None;
                }
            }

            gtfs
        }
        "f-dr5r-mtasubway" => {
            //https://www.mta.info/document/134521
            //Align the GTFS schedule schedule ids for the New York City Subway to the realtime ids by dropping the first underscore
            let mut gtfs = gtfs;

            let mut new_trips = HashMap::new();

            for (trip_id, trip) in gtfs.trips {
                let new_trip_id_split = trip_id.split_once('_');

                let matched_new_trip_id = match new_trip_id_split {
                    None => trip_id,
                    Some(new_trip_id_split) => new_trip_id_split.1.to_string(),
                };

                let mut trip = trip;

                trip.id = matched_new_trip_id.clone();

                new_trips.insert(matched_new_trip_id, trip);
            }

            gtfs.trips = new_trips;

            gtfs
        }
        // Auckland Transport
        _ => gtfs,
    }
}

pub(super) fn after_coach_policy(feed_id: &str, mut gtfs: Gtfs) -> Gtfs {
    if feed_id == "f-genentech" {
        let allowed_routes = [
            "1glenparki",
            "1glenparko",
            "2SSFI",
            "2SSFO",
            "3oysterpointferryo",
            "3OysterPointFerryi",
        ];

        gtfs.routes
            .retain(|route_id, _| allowed_routes.contains(&route_id.as_str()));

        gtfs.trips
            .retain(|_, trip| allowed_routes.contains(&trip.route_id.as_str()));
    }
    if feed_id == "f-uc~irvine~anteater~express" {
        gtfs.routes
            .retain(|route_id, route| route.long_name.as_deref() != Some("Emergency Management"));
    }

    if feed_id == "f-9q5-metro~losangeles~rail" {
        for (route_id, route) in gtfs.routes.iter_mut() {
            if (route.long_name.as_deref() == Some("Metro C Line")) {
                //      route.long_name = Some("Metro Chin Line".to_string())
            }

            if (route.long_name.as_deref() == Some("Metro K Line")) {
                //       route.long_name = Some("Metro Kyler Line".to_string())
            }
        }
    }

    if feed_id == "f-9mu-orangecountytransportationauthority" {
        gtfs.agencies = gtfs
            .agencies
            .into_iter()
            .map(|agency| {
                let mut agency = agency;
                //      agency.name = "Metro OC Bus, a subdivision of LA Metro".to_string();
                agency
            })
            .collect();

        gtfs.routes.remove("400");
        gtfs.routes.remove("401");
        gtfs.routes.remove("403");

        let mut trips_to_remove: Vec<String> = vec![];

        for (trip_id, trip) in gtfs.trips.iter() {
            if trip.route_id.as_str() == "401"
                || trip.route_id.as_str() == "400"
                || trip.route_id.as_str() == "403"
            {
                trips_to_remove.push(trip_id.clone());
            }
        }

        for trip_to_remove in trips_to_remove {
            gtfs.trips.remove(&trip_to_remove);
        }

        for (trip_id, trip) in gtfs.trips.iter_mut() {
            use titlecase::{Titlecase, titlecase};

            if let Some(headsign) = &mut trip.trip_headsign {
                *headsign = headsign.titlecase();
            }
        }
    }

    if feed_id == "f-9q5-metro~losangeles" {
        for (route_id, route) in gtfs.routes.iter_mut() {
            if route.long_name.as_deref() == Some("Metro G Line (Orange) 901") {
                route.long_name = Some("G 901".to_string())
            }

            if route.long_name.as_deref() == Some("Metro J Line (Silver) 910/950") {
                route.long_name = Some("J 910/950".to_string())
            }
        }

        gtfs.routes = gtfs
            .routes
            .into_iter()
            //remove anything from the route id that is the hyphen - or after
            .map(|(route_id, mut route)| {
                if let Some(hyphen_index) = route_id.find("-") {
                    route.id = route_id[0..hyphen_index].to_string();
                }
                (route.id.clone(), route)
            })
            .collect();

        //apply the same to the route id in the trip

        gtfs.trips = gtfs
            .trips
            .into_iter()
            //remove anything from the route id that is the hyphen - or after
            .map(|(trip_id, mut trip)| {
                if let Some(hyphen_index) = trip.route_id.find("-") {
                    trip.route_id = trip.route_id[0..hyphen_index].to_string();
                }
                (trip_id, trip)
            })
            .collect();
    }

    if feed_id == "f-9q5-metro~losangeles~rail" {
        for (trip_id, trip) in gtfs.trips.iter_mut() {
            for stop_t in trip.stop_times.iter_mut() {
                if let Some(headsign) = &mut stop_t.stop_headsign {
                    if headsign.contains("-") {
                        let split = headsign.split("-").collect::<Vec<&str>>();

                        *headsign = split[1].to_string();
                    }
                }
            }
        }
    }
    gtfs
}

const METRA_MINI_IDS: &[&str] = &[
    "UW", "BN", "SW", "RI", "ME", "HC", "MW", "MN", "NC", "UNW", "UN",
];
