// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use crate::gtfs_handlers::pfaedle::{profiles, run};
use gtfs_rapide::Gtfs;
use std::collections::HashSet;
use std::error::Error;

pub(super) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    match feed_id {
        "f-u8mb-odesa~city~council" => {
            let trips_path = format!("{}/trips.txt", path);
            let stop_times_path = format!("{}/stop_times.txt", path);

            // 1. Collect all valid trip_ids from trips.txt
            let trips_csv = std::fs::read_to_string(&trips_path)?;
            let mut trips_reader = csv::Reader::from_reader(trips_csv.as_bytes());

            let valid_trip_ids: HashSet<String> = trips_reader
                .records()
                .filter_map(|r| r.ok())
                .filter_map(|r| r.get(0).map(|s| s.to_string())) // Assuming trip_id is the first column
                .collect();

            // 2. Filter stop_times.txt to remove orphans
            let stop_times_csv = std::fs::read_to_string(&stop_times_path)?;
            let mut st_reader = csv::Reader::from_reader(stop_times_csv.as_bytes());
            let headers = st_reader.headers()?.clone();

            let mut valid_stop_times = Vec::new();
            let mut total_st_rows = 0;
            let mut removed_st_count = 0;

            for result in st_reader.records() {
                let record = result?;
                total_st_rows += 1;

                // Assuming trip_id is the second column (index 1) in stop_times.txt
                if let Some(trip_id) = record.get(1) {
                    if valid_trip_ids.contains(trip_id) {
                        valid_stop_times.push(record);
                    } else {
                        removed_st_count += 1;
                    }
                }
            }

            // 3. Write the cleaned stop_times back to the file system
            let mut wtr = csv::Writer::from_writer(Vec::new());
            wtr.write_record(&headers)?;
            for record in valid_stop_times {
                wtr.write_record(&record)?;
            }

            let final_csv = String::from_utf8(wtr.into_inner()?)?;
            std::fs::write(&stop_times_path, final_csv)?;

            println!(
                "Odesa Data Integrity: Removed {} orphaned stop times out of {} total records.",
                removed_st_count, total_st_rows
            );
        }
        "f-rejseplanen~dk~gtfs" => {
            run(path, &profiles::EUROPE_RAIL_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-u-nl" => {
            run(path, &profiles::EUROPE_RAIL_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-u3h-koleje~dolnoslaskie" => {
            run(path, &profiles::EUROPE_RAIL_RAIL_RS_REPLACE).await?;
        }
        "f-u8v-kyivpastrans"
        | "f-u8g1-khmelnytskyi~city~council"
        | "f-u8fx-rivne~city~council"
        | "f-u89w-ivano~frankivsk~city~council"
        | "f-u8v7-bila~tserkva~city~council"
        | "f-u8du-kamianets~podilskyi~city~council"
        | "f-u8xs-oleksandriia~city~council" => {
            run(path, &profiles::UKRAINE_RS_REPLACE_COLOURS).await?;
        }
        "f-u05-tcl~systral" => {
            run(path, &profiles::FRANCE_RS_REPLACE_COLOURS).await?;
        }
        "f-hauts~de~france~du~nord~1"
        | "f-dunkerque~fr"
        | "f-hauts~de~france~du~nord~2"
        | "f-rhdf62com~seau~interurbain~fr"
        | "f-rhdf80com~seau~interurbain~fr"
        | "f-rhdf80sco~seau~scolaire~fr"
        | "f-auvergne~rhône~alpes~oùra"
        | "f-lyneo2024~seau~lyneo~fr"
        | "f-rhdf02sco~seau~scolaire~fr"
        | "f-gbqu-semitan"
        | "f-gbwc-mobibreizh"
        | "f-hauts~de~france~loise~1"
        | "f-sp9x-normandie" => {
            run(path, &profiles::FRANCE_RS_REPLACE_COLOURS).await?;
        }
        "f-hauts~de~france~pas~de~calais" => {
            run(path, &profiles::FRANCE_RS_KEEP_COLOURS).await?;
        }
        "f-mobigo~nièvre" => {
            run(path, &profiles::FRANCE_RS_KEEP_COLOURS).await?;
        }
        "f-mobigo~yonne" => {
            run(path, &profiles::FRANCE_RS_KEEP_COLOURS).await?;
        }
        "f-hauts~de~france~somme" => {
            run(path, &profiles::FRANCE_RS_KEEP_COLOURS).await?;
        }
        "f-ametis" => {
            run(path, &profiles::FRANCE_RS_KEEP_COLOURS).await?;
        }
        "f-artis~arras" => {
            run(path, &profiles::FRANCE_RS_REPLACE_COLOURS).await?;
        }
        "f-hauts~de~france~laisne" => {
            run(path, &profiles::FRANCE_RS_KEEP_COLOURS).await?;
        }
        "f-keolis~dijon~fr" => {
            run(path, &profiles::FRANCE_RS_REPLACE_COLOURS).await?;
        }
        "f-mobigo~côte~dor" => {
            run(path, &profiles::FRANCE_RS_REPLACE_COLOURS).await?;
        }
        "f-ouigo" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-trenitalia~netex" | "f-eyc-cp" => {
            run(path, &profiles::EUROPE_RAIL_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-thello" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-mavcsoport" | "f-u2e-idsjmk" | "f-pol~regio~pl" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-u3j-lodzka~kolej~aglomeracyjna" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-hzpp" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-pkp~intercity~pl" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-oebb~at" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-czptt" => {
            run(path, &profiles::EUROPE_RAIL_BROSI_REPLACE_COLOURS).await?;
        }
        "f-u2s1vm0ergtc~bratislava" | "f-bratislave~regionálnej" => {
            run(path, &profiles::BRATISLAVA_RS_REPLACE_COLOURS).await?;
        }
        "f-u0-switzerland" => {
            // 2 passes requried

            run(path, &profiles::EUROPE_RAIL_RAIL_BROSI_KEEP_COLOURS).await?;

            run(
                path,
                &profiles::SWITZERLAND_LOCAL_LOCAL_MODES_BROSI_KEEP_COLOURS,
            )
            .await?;
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn normalize_gtfs(feed_id: &str, gtfs: Gtfs) -> Gtfs {
    match feed_id {
        "f-u09-île~de~france~mobilités" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                //delete trip_headsign that are "RATP"
                if let Some(trip_headsign) = trip.trip_headsign.as_deref() {
                    if trip_headsign == "RATP" {
                        trip.trip_headsign = None;
                    }
                }
            }

            gtfs
        }
        "f-sncf~fr" => {
            let mut gtfs = gtfs;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                if trip.trip_short_name.is_none() && trip.trip_headsign.is_some() {
                    trip.trip_short_name = trip.trip_headsign.clone();
                    trip.trip_headsign = None;
                }
            }

            gtfs
        }
        "f-u0-switzerland" => crate::gtfs_handlers::gtfs_de_cleanup::gtfs_ch_cleanup(gtfs),
        "f-u4-ruter~flybussen~stfoldkollektivtrafikk~hedmarktrafikk~oppla" => {
            crate::gtfs_handlers::remove_agencies::remove_agencies(
                gtfs,
                &Vec::from([String::from("Avinor")]),
            )
        }
        "f-sp9x-normandie" => crate::gtfs_handlers::remove_agencies::remove_agencies(
            gtfs,
            &Vec::from([String::from("Nomad Train (SNCF, Région Normandie)")]),
        ),
        "f-gbwc-mobibreizh" => crate::gtfs_handlers::remove_agencies::remove_agencies(
            gtfs,
            &Vec::from([String::from("TER BreizhGo")]),
        ),
        "f-Ostösterreich~Österreich" => crate::gtfs_handlers::remove_agencies::remove_agencies(
            gtfs,
            &Vec::from([String::from("Wiener Linien GmbH & Co KG")]),
        ),
        _ => gtfs,
    }
}

pub(super) fn after_coach_policy(feed_id: &str, mut gtfs: Gtfs) -> Gtfs {
    if feed_id == "f-u0-sncf~tgv" || feed_id == "f-u0-sncf~ter" || feed_id == "f-u0-sncf~intercites"
    {
        gtfs.trips = gtfs
            .trips
            .into_iter()
            .map(|(trip_id, trip)| {
                let mut trip = trip;
                if trip.trip_short_name == None {
                    trip.trip_short_name = trip.trip_headsign.clone();
                    trip.trip_headsign = None;
                }
                (trip_id, trip)
            })
            .collect();
    }
    gtfs
}
