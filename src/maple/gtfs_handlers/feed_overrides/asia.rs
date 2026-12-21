// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use catenary::schedule_filtering::include_only_route_types;
use crate::gtfs_handlers::pfaedle::{profiles, run};
use gtfs_rapide::Gtfs;
use std::error::Error;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;

pub(super) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    match feed_id {
        "f-china~railway" => {
            run(path, &profiles::CHINA_RAIL_RS_REPLACE).await?;
        }
        crate::lta_schedule::FEED_ID => {
            run(path, &profiles::SINGAPORE_BROSI_REPLACE_COLOURS).await?;
        }
        "f-ktmb" => {
            let stops_txt_path = format!("{}/stops.txt", path);

            let mut file = OpenOptions::new()
                .write(true)
                .append(true)
                .open(stops_txt_path)?;

            writeln!(file, "37200,Tampoi,1.515891,103.741847")?;
        }
        "f-seoulmetro" => {
            run(path, &profiles::SOUTH_KOREA_RS_REPLACE).await?;
        }
        "f-jr~east" => {
            run(path, &profiles::JAPAN_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-mir~tsukuba" => {
            run(path, &profiles::JAPAN_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-tobu" => {
            run(path, &profiles::JAPAN_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-tokyo~metro" => {
            run(path, &profiles::JAPAN_RAIL_RS_REPLACE_COLOURS).await?;
        }
        "f-toei~metro" => {
            run(path, &profiles::JAPAN_RAIL_RS_REPLACE_COLOURS).await?;
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn after_pfaedle(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    if feed_id == "f-tdx~tw" {
        let files_to_remove = [
            "pathways.txt",
            "fare_attributes.txt",
            "fare_rules.txt",
            "fare_products.txt",
            "fare_leg_rules.txt",
            "fare_transfer_rules.txt",
            "fare_media.txt",
            "rider_categories.txt",
            "areas.txt",
            "stop_areas.txt",
            "networks.txt",
            "route_networks.txt",
            "timeframes.txt",
        ];

        for filename in files_to_remove {
            let file_path = Path::new(path).join(filename);
            if file_path.exists() {
                std::fs::remove_file(&file_path)?;
                println!("Removed {} for feed {}", filename, feed_id);
            }
        }

        let cleared_direction_ids = clear_invalid_trips_direction_ids(&path)?;
        if cleared_direction_ids > 0 {
            println!(
                "Cleared {} invalid direction_id values from trips.txt for feed {}",
                cleared_direction_ids, feed_id
            );
        }
    }
    Ok(())
}

fn clear_invalid_trips_direction_ids(
    gtfs_path: &str,
) -> Result<usize, Box<dyn Error + Send + Sync>> {
    let trips_path = Path::new(gtfs_path).join("trips.txt");
    if !trips_path.exists() {
        return Ok(0);
    }

    let mut rdr = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&trips_path)?;
    let headers = rdr.headers()?.clone();

    let Some(direction_id_index) = headers.iter().position(|header| header == "direction_id")
    else {
        return Ok(0);
    };

    let temp_path = Path::new(gtfs_path).join("trips.txt.tmp");
    let mut wtr = csv::WriterBuilder::new()
        .flexible(true)
        .from_path(&temp_path)?;
    wtr.write_record(&headers)?;

    let mut cleared = 0usize;

    for result in rdr.records() {
        let record = result?;
        let mut fields = record.iter().map(str::to_owned).collect::<Vec<_>>();

        if let Some(direction_id) = fields.get_mut(direction_id_index) {
            match direction_id.trim() {
                "0" => *direction_id = "0".to_string(),
                "1" => *direction_id = "1".to_string(),
                "" => direction_id.clear(),
                _ => {
                    direction_id.clear();
                    cleared += 1;
                }
            }
        }

        wtr.write_record(&fields)?;
    }

    wtr.flush()?;
    drop(wtr);
    drop(rdr);

    std::fs::rename(temp_path, trips_path)?;
    Ok(cleared)
}


pub(super) fn normalize_gtfs(feed_id: &str, gtfs: Gtfs) -> Gtfs {
    match feed_id {
        "f-hongkong~justusewheels" => {
            let route_types = vec![gtfs_rapide::RouteType::Subway];

            let gtfs = include_only_route_types(gtfs, route_types, true);

            let mut gtfs = gtfs;

            gtfs
        }
        _ => gtfs,
    }
}
