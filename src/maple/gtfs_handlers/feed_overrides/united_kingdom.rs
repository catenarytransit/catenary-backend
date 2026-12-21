// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use crate::gtfs_handlers::pfaedle::{profiles, run};
use std::collections::HashSet;
use std::error::Error;
use std::path::Path;

pub(super) fn before_route_colours(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    if is_dft_uk_static_feed(feed_id) {
        remove_dft_excluded_agencies(Path::new(path), feed_id)?;
    }
    Ok(())
}

pub(super) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    match feed_id {
        id if is_dft_uk_static_feed(id) => {
            run(path, &profiles::GREAT_BRITAIN_RS_REPLACE_COLOURS).await?;
        }
        "f-networkrail" => {
            run(path, &profiles::EUROPE_RAIL_RAIL_BROSI_KEEP_COLOURS).await?;
        }
        _ => {}
    }
    Ok(())
}

fn is_dft_uk_static_feed(feed_id: &str) -> bool {
    feed_id
        .strip_prefix("f-bus~dft~gov~uk~")
        .is_some_and(|suffix| !suffix.is_empty() && suffix != "rt")
}


// Filter the extracted CSVs, not the parsed GTFS: Pfaedle reads these files directly.
fn filter_dft_csv(
    path: &Path,
    mut keep: impl FnMut(
        &csv::StringRecord,
        &csv::StringRecord,
    ) -> Result<bool, Box<dyn Error + Send + Sync>>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut reader = csv::ReaderBuilder::new().flexible(true).from_path(path)?;
    let headers = reader.headers()?.clone();
    let temporary = path.with_extension("txt.dft-filter.tmp");
    let mut writer = csv::WriterBuilder::new()
        .flexible(true)
        .from_path(&temporary)?;
    writer.write_record(&headers)?;
    for row in reader.records() {
        let row = row?;
        if keep(&headers, &row)? {
            writer.write_record(&row)?;
        }
    }
    writer.flush()?;
    drop(writer);
    drop(reader);
    std::fs::rename(temporary, path)?;
    Ok(())
}

fn dft_csv_field<'a>(
    headers: &csv::StringRecord,
    row: &'a csv::StringRecord,
    field: &str,
) -> Result<&'a str, Box<dyn Error + Send + Sync>> {
    headers
        .iter()
        .position(|h| h == field)
        .and_then(|i| row.get(i))
        .ok_or_else(|| format!("Missing GTFS field {field}").into())
}

fn is_flixbus_agency(name: &str) -> bool {
    let name = name.trim().to_ascii_lowercase();
    name == "flixbus" || name.starts_with("flixbus-") || name.starts_with("flixbus ")
}

fn is_dft_excluded_agency(feed_id: &str, name: &str) -> bool {
    is_dft_uk_static_feed(feed_id)
        && (is_flixbus_agency(name)
            || (feed_id == "f-bus~dft~gov~uk~greater~london"
                && name.trim().eq_ignore_ascii_case("National Express")))
}

fn remove_dft_excluded_agencies(
    gtfs_path: &Path,
    feed_id: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(gtfs_path.join("agency.txt"))?;
    let headers = reader.headers()?.clone();
    let mut agencies = HashSet::new();
    for row in reader.records() {
        let row = row?;
        if is_dft_excluded_agency(feed_id, dft_csv_field(&headers, &row, "agency_name")?) {
            agencies.insert(dft_csv_field(&headers, &row, "agency_id")?.to_owned());
        }
    }
    drop(reader);
    if agencies.is_empty() {
        return Ok(());
    }

    let mut routes = HashSet::new();
    filter_dft_csv(&gtfs_path.join("routes.txt"), |headers, row| {
        if agencies.contains(dft_csv_field(headers, row, "agency_id")?) {
            routes.insert(dft_csv_field(headers, row, "route_id")?.to_owned());
            Ok(false)
        } else {
            Ok(true)
        }
    })?;
    let mut trips = HashSet::new();
    filter_dft_csv(&gtfs_path.join("trips.txt"), |headers, row| {
        if routes.contains(dft_csv_field(headers, row, "route_id")?) {
            trips.insert(dft_csv_field(headers, row, "trip_id")?.to_owned());
            Ok(false)
        } else {
            Ok(true)
        }
    })?;
    for file in ["stop_times.txt", "frequencies.txt"] {
        let path = gtfs_path.join(file);
        if file == "stop_times.txt" || path.exists() {
            filter_dft_csv(&path, |headers, row| {
                Ok(!trips.contains(dft_csv_field(headers, row, "trip_id")?))
            })?;
        }
    }
    // Optional route/trip-specific transfers must not reference removed services.
    let transfers = gtfs_path.join("transfers.txt");
    if transfers.exists() {
        filter_dft_csv(&transfers, |headers, row| {
            for (field, ids) in [
                ("from_route_id", &routes),
                ("to_route_id", &routes),
                ("from_trip_id", &trips),
                ("to_trip_id", &trips),
            ] {
                if let Some(i) = headers.iter().position(|h| h == field) {
                    if row.get(i).is_some_and(|id| ids.contains(id)) {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        })?;
    }
    filter_dft_csv(&gtfs_path.join("agency.txt"), |headers, row| {
        Ok(!agencies.contains(dft_csv_field(headers, row, "agency_id")?))
    })?;
    println!(
        "Removed excluded agencies from DfT feed {feed_id}: {} agencies, {} routes, {} trips",
        agencies.len(),
        routes.len(),
        trips.len()
    );
    Ok(())
}


#[cfg(test)]
mod dft_uk_static_feed_tests {
    use super::{is_dft_excluded_agency, is_dft_uk_static_feed, is_flixbus_agency};

    #[test]
    fn national_express_excluded_only_from_greater_london() {
        let london = "f-bus~dft~gov~uk~greater~london";
        let other = "f-bus~dft~gov~uk~hertfordshire";
        for name in ["National Express", " national EXPRESS "] {
            assert!(is_dft_excluded_agency(london, name));
            assert!(!is_dft_excluded_agency(other, name));
        }
        for name in [
            "National Express West Midlands",
            "Arriva London",
            "FlixTrain",
        ] {
            assert!(!is_dft_excluded_agency(london, name));
        }
        for feed in [london, other] {
            assert!(is_dft_excluded_agency(feed, "FlixBus UK"));
        }
        assert!(!is_dft_excluded_agency("f-bus~dft~gov~uk~rt", "FlixBus"));
    }

    #[test]
    fn matches_flixbus_agency_variants_only() {
        for name in ["FlixBus", "flixbus", " FlixBus-de ", "FlixBus UK"] {
            assert!(is_flixbus_agency(name));
        }
        for name in ["FlixTrain", "National Express", "Arriva London"] {
            assert!(!is_flixbus_agency(name));
        }
    }

    #[test]
    fn matches_legacy_and_split_static_feeds() {
        for feed_id in [
            "f-bus~dft~gov~uk~england",
            "f-bus~dft~gov~uk~scotland",
            "f-bus~dft~gov~uk~wales",
            "f-bus~dft~gov~uk~greater~london",
            "f-bus~dft~gov~uk~greater~manchester",
            "f-bus~dft~gov~uk~hertfordshire",
            "f-bus~dft~gov~uk~other",
            "f-bus~dft~gov~uk~future~county",
        ] {
            assert!(is_dft_uk_static_feed(feed_id), "{feed_id}");
        }
    }

    #[test]
    fn excludes_realtime_and_unrelated_feeds() {
        for feed_id in [
            "f-bus~dft~gov~uk~rt",
            "f-bus~dft~gov~uk",
            "f-bus~dft~gov~uk~",
            "f-bus~dft~gov~ukraine~county",
            "f-nationalrail~uk",
        ] {
            assert!(!is_dft_uk_static_feed(feed_id), "{feed_id}");
        }
    }
}
