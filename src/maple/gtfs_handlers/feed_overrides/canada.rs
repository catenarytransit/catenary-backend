// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use crate::gtfs_handlers::pfaedle::{profiles, run};
use gtfs_rapide::Gtfs;
use rgb::Rgb;
use std::error::Error;

pub(super) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    match feed_id {
        "f-dpz-gotransit" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_RAIL_RS_REPLACE).await?;
        }
        "f-f25d-socitdetransportdemontral" => {
            run(path, &profiles::NORTH_AMERICA_RAIL_METRO_RS_REPLACE).await?;
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn normalize_gtfs(feed_id: &str, gtfs: Gtfs) -> Gtfs {
    match feed_id {
        "f-dpz-gotransit" | "f-dpz2-upexpress" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                // remove stop headsigns such as "Kipling GO 08:42 - Union Station GO 09:03"
                for stoptime in trip.stop_times.iter_mut() {
                    stoptime.stop_headsign = None;
                }

                //trip id uses "YYYYMMDD-ROUTE-TRIP" format, "20260424-MI-2722" so extracting the last element is the trip number
                let trip_id_split: Vec<&str> = trip.id.split('-').collect();

                let trip_short_name = trip_id_split[trip_id_split.len() - 1];

                trip.trip_short_name = Some(trip_short_name.to_string());

                //forces recomputation downstream in Maple, so "MI - Union Station GO" will be replaced with "Union Station"
                trip.trip_headsign = None;
            }
            gtfs
        }
        "f-bctransit~fraser~valley~region" => {
            let mut gtfs = gtfs;

            for agency in gtfs.agencies.iter_mut() {
                if agency.name == "BCTransit" {
                    agency.name = String::from("Fraser Valley Region - BC Transit");
                }
            }

            gtfs
        }
        "f-bctransit~east~kootenay~region" => {
            let mut gtfs = gtfs;

            for agency in gtfs.agencies.iter_mut() {
                if agency.name.as_str() == "BCTransit" {
                    agency.name = String::from("East Kootenay Region - BC Transit");
                }
            }

            gtfs
        }
        "f-c28-bctransit~victoriaregionaltransitsystem" => {
            let mut gtfs = gtfs;

            for agency in gtfs.agencies.iter_mut() {
                if agency.name.as_str() == "BCTransit" {
                    agency.name = String::from("Victoria - BC Transit");
                }
            }

            gtfs
        }
        "f-c3nf-calgarytransit" => {
            //colour correct red line route short name 201

            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                if let Some(short_name) = route.short_name.as_deref() {
                    if short_name == "201" {
                        route.color = Some(Rgb {
                            r: 238,
                            g: 27,
                            b: 44,
                        });
                    }
                    if short_name == "MP" {
                        route.color = Some(Rgb {
                            r: 140,
                            g: 72,
                            b: 153,
                        });
                    }
                    if short_name == "MO" {
                        route.color = Some(Rgb {
                            r: 245,
                            g: 137,
                            b: 36,
                        });
                    }
                    if short_name == "MT" {
                        route.color = Some(Rgb {
                            r: 0,
                            g: 156,
                            b: 167,
                        });
                    }
                    if short_name == "MY" {
                        route.color = Some(Rgb {
                            r: 254,
                            g: 198,
                            b: 14,
                        });
                        route.text_color = Some(Rgb { r: 0, g: 0, b: 0 });
                    }
                }
            }

            gtfs
        }
        "f-ontario~northland~ca" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                let mut is_rail = false;
                if let Some(long_name) = route.long_name.as_deref() {
                    match long_name {
                        "Northlander Northbound" => {
                            route.short_name = Some("Northlander".to_string());
                            route.route_type = gtfs_rapide::RouteType::Rail;
                            is_rail = true;
                        }
                        "Northlander Southbound" => {
                            route.short_name = Some("Northlander".to_string());
                            route.route_type = gtfs_rapide::RouteType::Rail;
                            is_rail = true;
                        }
                        "Moosonee - Cochrane" => {
                            route.short_name = Some("Polar Bear Express".to_string());
                            route.route_type = gtfs_rapide::RouteType::Rail;
                            is_rail = true;
                        }
                        "Cochrane - Moosonee" => {
                            route.short_name = Some("Polar Bear Express".to_string());
                            route.route_type = gtfs_rapide::RouteType::Rail;
                            is_rail = true;
                        }
                        _ => {}
                    }
                }

                if !is_rail {
                    route.short_name = Some(format!("ONTC {}", route.id));
                    route.route_type =
                        gtfs_rapide::RouteType::Extended(gtfs_rapide::ExtendedRouteType::Coach);
                }
            }

            for trip in gtfs.trips.values_mut() {
                // Trip ID uses "[timetable]:[trip number]:[internal data]" format
                // Example: 604:1634:31542
                let trip_id_split: Vec<&str> = trip.id.split(':').collect();

                let trip_short_name = trip_id_split[1];
                let trip_short_name = if trip_short_name.len() == 6 {
                    format!("{}-{}", &trip_short_name[..3], &trip_short_name[3..])
                } else {
                    trip_short_name.to_string()
                };

                trip.trip_short_name = Some(trip_short_name);
            }

            gtfs
        }
        "f-viarail~traindecharlevoix" => {
            let mut gtfs = gtfs;

            gtfs.routes.retain(|route_id, route| route_id != "119-120");

            gtfs.trips
                .retain(|trip_id, trip| trip.route_id != "119-120");

            gtfs
        }
        _ => gtfs,
    }
}
