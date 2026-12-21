// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use crate::gtfs_handlers::pfaedle::{profiles, run};
use gtfs_rapide::Gtfs;
use rgb::Rgb;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::error::Error;

pub(super) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    match feed_id {
        "f-q-transperth~transalbany~transbunbury~transbusselton~transgera" => {
            run(path, &profiles::WESTERN_AUSTRALIA_RS_REPLACE_COLOURS).await?;
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn normalize_gtfs(feed_id: &str, gtfs: Gtfs) -> Gtfs {
    match feed_id {
        "f-r6-nswtrainlink~sydneytrains~buswayswesternsydney~interlinebus" => {
            //there's 8184 school buses in the feed. I'm removing them lmfao.
            let mut gtfs = gtfs;

            let route_ids_to_keep = gtfs
                .routes
                .iter()
                .filter_map(|(route_id, route)| match route.desc {
                    Some(ref desc) => {
                        if desc.as_str().contains("School") {
                            None
                        } else {
                            Some(route_id)
                        }
                    }
                    _ => Some(route_id),
                })
                .cloned()
                .collect::<BTreeSet<_>>();

            let trips_to_keep = gtfs
                .trips
                .iter()
                .filter_map(|(trip_id, trip)| {
                    route_ids_to_keep
                        .contains(&trip.route_id)
                        .then_some(trip_id)
                })
                .cloned()
                .collect::<BTreeSet<_>>();

            gtfs.trips
                .retain(|trip_id, _| trips_to_keep.contains(trip_id));

            gtfs.routes
                .retain(|route_id, _| route_ids_to_keep.contains(route_id));

            println!("Filtered NSW, removed school buses");
            gtfs.print_stats();
            gtfs
        }
        "f-r7h-translink" => {
            let mut gtfs = gtfs;

            let mut cut_route_ids: HashSet<String> = HashSet::new();

            let mut gtfs_routes_new: HashMap<String, gtfs_rapide::Route> = HashMap::new();

            for (route_id, route) in gtfs.routes.iter() {
                if route_id.contains("-") {
                    cut_route_ids.insert(route_id.to_string());

                    let new_route_id = route_id.split('-').collect::<Vec<&str>>()[0].to_string();

                    let mut route = route.clone();

                    route.id = new_route_id.clone();
                    gtfs_routes_new.insert(new_route_id, route);
                } else {
                    gtfs_routes_new.insert(route_id.to_string(), route.clone());
                }
            }

            gtfs.routes = gtfs_routes_new;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                if cut_route_ids.contains(&trip.route_id) {
                    let new_route_id =
                        trip.route_id.split('-').collect::<Vec<&str>>()[0].to_string();
                    trip.route_id = new_route_id;
                }
            }

            gtfs
        }
        "f-rck-gowest~sealinkgroup~atairporter~atmetro~thepartybuscompany" => {
            let mut gtfs = gtfs;

            // Get rid of pre-City Rail Link routes
            // Get rid of Te Huia
            let route_ids_to_delete =
                vec!["HUIA-404", "EAST-201", "WEST-201", "STH-201", "ONE-201"];

            gtfs.routes
                .retain(|route_id, _| !route_ids_to_delete.contains(&route_id.as_str()));

            gtfs.trips
                .retain(|trip_id, trip| !route_ids_to_delete.contains(&trip.route_id.as_str()));

            // Make last stop headsign be "[Last stop]"
            // Some trips have completely wrong last stop headsigns
            for trip in gtfs.trips.values_mut() {
                if let Some(last_stop) = trip.stop_times.last_mut() {
                    last_stop.stop_headsign = Some("[Last stop]".to_string());
                }
            }

            println!("Filtered Auckland");
            gtfs.print_stats();
            gtfs
        }
        "f-busit~nz" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                if let Some(long_name) = route.long_name.as_deref() {
                    match long_name {
                        "Te Huia" => {
                            route.short_name = Some("Te Huia".to_string());
                            route.long_name = Some("Te Huia".to_string());

                            // Yellow, the accent color of their marketing
                            // graphics and their physical trains
                            // #F5BA0C
                            route.color = Some(Rgb {
                                r: 0xF5,
                                g: 0xBA,
                                b: 0x0C,
                            });
                        }
                        _ => {}
                    }
                }
            }

            gtfs
        }
        _ => gtfs,
    }
}
