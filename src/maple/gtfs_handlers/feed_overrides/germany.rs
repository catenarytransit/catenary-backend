// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use crate::gtfs_handlers::pfaedle::{profiles, run};
use gtfs_rapide::Gtfs;
use std::collections::HashSet;
use std::error::Error;
use std::path::Path;

pub(super) fn before_route_colours(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    if feed_id == "f-gtfs~de~bayern" {
        normalize_bayern_bus_routes(path)?;
    }
    Ok(())
}

pub(super) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    match feed_id {
        "f-u3-günterangergüterverkehrsgmbh~coomnibusvermietungkg~fritzbeh" => {
            run(
                path,
                &profiles::EUROPE_RAIL_RAIL_SUBWAY_TRAM_RS_REPLACE_COLOURS,
            )
            .await?;

            run(
                path,
                &profiles::GERMANY_BUS_COACH_TROLLEYBUS_RS_REPLACE_COLOURS,
            )
            .await?;
        }
        "f-gtfs~de"
        | "f-gtfs~de~bayern"
        | "f-gtfs~de~berlin"
        | "f-gtfs~de~brandenburg"
        | "f-gtfs~de~bremen"
        | "f-gtfs~de~hamburg"
        | "f-gtfs~de~hessen"
        | "f-gtfs~de~mecklenburg~vorpommern"
        | "f-gtfs~de~baden~württemberg"
        | "f-gtfs~de~niedersachsen"
        | "f-gtfs~de~nordrhein~westfalen"
        | "f-gtfs~de~rheinland~pfalz"
        | "f-gtfs~de~saarland"
        | "f-gtfs~de~sachsen~anhalt"
        | "f-gtfs~de~sachsen"
        | "f-gtfs~de~schleswig~holstein"
        | "f-gtfs~de~thüringen"
        | "f-gtfs~de~deutsche~bahn" => {
            // Remove banned agencies (duplicates from other feeds) before processing
            crate::raw_file_agency_remover::remove_banned_agencies(
                path,
                &[
                    //covered by other agencies with realtime data as well
                    "SNCF",
                    "SNCB",
                    "FlixBus-de",
                    "FlixTrain-de",
                    "SBB",
                    // f-münchner~verkehrsgesellschaft~mvg
                    //"U-Bahn München",
                    //"Stadtwerke München",
                    //"Straßenbahn München",
                    "Österreichische Bundesbahnen",
                    "ÖBB",
                    "Berliner Verkehrsbetriebe",
                    "Karlsruher Verkehrsverbund",
                    "Hochbahn U-Bahn",
                    "RNV LU-MA (Strab)",
                    "Nachtverkehr Ausstieg",
                    // VBB
                    "S-Bahn Berlin GmbH",
                    //f-u3-günterangergüterverkehrsgmbh~coomnibusvermietungkg~fritzbeh
                    "Barnimer Busgesellschaft mbH",
                    //VVS
                    "Nachtbus (SSB)",
                    "Bus (SSB)",
                    "Privatunternehmer-Bus (VVS)",
                ],
            )?;

            run(
                path,
                &profiles::EUROPE_RAIL_RAIL_SUBWAY_TRAM_BROSI_REPLACE_COLOURS,
            )
            .await?;

            run(
                path,
                &profiles::GERMANY_BUS_COACH_TROLLEYBUS_FERRY_RS_REPLACE_COLOURS,
            )
            .await?;
        }
        "f-vvs~de" => {}
        "f-münchner~verkehrsgesellschaft~mvg" => {
            run(path, &profiles::GERMANY_RS_KEEP_COLOURS).await?;
        }
        "f-u1j-kvbkölnerverkehrs~betriebeag~wupsiwupsigmbh~dbdeutschebahn" => {
            run(path, &profiles::EUROPE_RAIL_RS_REPLACE_COLOURS).await?;
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn normalize_gtfs(feed_id: &str, gtfs: Gtfs) -> Gtfs {
    match feed_id {
        "f-gtfs~de~nordrhein~westfalen" => {
            let mut gtfs = gtfs;
            let bogestra_agency_ids: HashSet<&str> = gtfs
                .agencies
                .iter()
                .filter(|agency| agency.name == "BOGESTRA Bus")
                .filter_map(|agency| agency.id.as_deref())
                .collect();
            let only_bogestra_agency =
                gtfs.agencies.len() == 1 && gtfs.agencies[0].name == "BOGESTRA Bus";
            let mut buses = 0usize;
            let mut trams = 0usize;

            for route in gtfs.routes.values_mut() {
                if !is_bogestra_bus_agency(
                    route.agency_id.as_deref(),
                    &bogestra_agency_ids,
                    only_bogestra_agency,
                ) {
                    continue;
                }
                let target = bogestra_route_type(route.short_name.as_deref());
                if target == gtfs_rapide::RouteType::Tramway {
                    trams += 1;
                } else {
                    buses += 1;
                }
                route.route_type = target;
            }

            println!(
                "Normalized BOGESTRA Bus route types for {}: {} trams, {} buses",
                feed_id, trams, buses
            );
            gtfs
        }
        "f-vvs~de" => {
            let mut gtfs = gtfs;

            let route_ids_to_delete = vec![
                "de:vvs:10001_:",
                "de:vvs:10002_:",
                "de:vvs:10003_:",
                "de:vvs:10004_:",
                "de:vvs:10005_:",
                "de:vvs:10006_:",
                "de:vvs:10060_:",
            ];

            gtfs.routes
                .retain(|route_id, _| !route_ids_to_delete.contains(&route_id.as_str()));

            gtfs.trips
                .retain(|_trip_id, trip| !route_ids_to_delete.contains(&trip.route_id.as_str()));

            println!("Filtered duplicated S-Bahn out of VVS");
            gtfs.print_stats();
            gtfs
        }
        "f-ahverkehrsverbund~schleswig~holstein~nah" => {
            crate::gtfs_handlers::remove_agencies::remove_agencies(
                gtfs,
                &Vec::from([String::from("DB Fernverkehr (Codesharing)")]),
            )
        }
        _ => gtfs,
    }
}

// Correct the raw route types before Pfaedle selects a transport network.
fn normalize_bayern_bus_routes(gtfs_path: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut agencies = csv::Reader::from_path(Path::new(gtfs_path).join("agency.txt"))?;
    let headers = agencies.headers()?.clone();
    let name_index = headers
        .iter()
        .position(|h| h == "agency_name")
        .ok_or("agency.txt missing agency_name")?;
    let id_index = headers.iter().position(|h| h == "agency_id");
    let mut agency_ids = HashSet::new();
    let mut agency_count = 0;
    for record in agencies.records() {
        let record = record?;
        agency_count += 1;
        if matches!(
            record.get(name_index),
            Some("Bus Nürnberg" | "Weissenburg" | "Ansbach Bd 6_2" | "Ansbach Bd 6_1")
        ) {
            agency_ids.insert(
                id_index
                    .and_then(|i| record.get(i))
                    .unwrap_or("")
                    .to_owned(),
            );
        }
    }
    if agency_ids.is_empty() {
        return Ok(());
    }

    let routes_path = Path::new(gtfs_path).join("routes.txt");
    let temp_path = routes_path.with_extension("txt.tmp");
    let mut routes = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&routes_path)?;
    let headers = routes.headers()?.clone();
    let id_index = headers.iter().position(|h| h == "agency_id");
    let type_index = headers
        .iter()
        .position(|h| h == "route_type")
        .ok_or("routes.txt missing route_type")?;
    let mut writer = csv::WriterBuilder::new()
        .flexible(true)
        .from_path(&temp_path)?;
    writer.write_record(&headers)?;
    for record in routes.records() {
        let record = record?;
        let id = id_index.and_then(|i| record.get(i)).unwrap_or("");
        let matches_agency = if id.is_empty() {
            agency_count == 1
        } else {
            agency_ids.contains(id)
        };
        if matches_agency {
            let mut fields: Vec<&str> = record.iter().collect();
            *fields
                .get_mut(type_index)
                .ok_or("route missing route_type")? = "3";
            writer.write_record(&fields)?;
        } else {
            writer.write_record(&record)?;
        }
    }
    writer.flush()?;
    drop(writer);
    drop(routes);
    std::fs::rename(temp_path, routes_path)?;
    Ok(())
}

// GTFS permits missing route agency_id only for a single-agency feed.
// In a regional multi-agency feed, do not reassign ambiguous routes.
fn is_bogestra_bus_agency(
    route_agency_id: Option<&str>,
    bogestra_agency_ids: &HashSet<&str>,
    only_bogestra_agency: bool,
) -> bool {
    match route_agency_id {
        Some(id) => bogestra_agency_ids.contains(id),
        None => only_bogestra_agency,
    }
}

// The BOGESTRA Bus agency also carries tram and Stadtbahn services.
// Keep these GTFS route_type 0; normalize the other services to bus (3).
fn bogestra_route_type(short_name: Option<&str>) -> gtfs_rapide::RouteType {
    const TRAMS: [&str; 11] = [
        "107", "301", "302", "305", "306", "308", "309", "310", "316", "318", "U35",
    ];
    if short_name.is_some_and(|name| TRAMS.contains(&name.trim())) {
        gtfs_rapide::RouteType::Tramway
    } else {
        gtfs_rapide::RouteType::Bus
    }
}

#[cfg(test)]
mod bogestra_route_type_tests {
    use super::{bogestra_route_type, is_bogestra_bus_agency};
    use gtfs_rapide::RouteType;
    use std::collections::HashSet;

    #[test]
    fn tram_and_stadtbahn_lines_are_exempt() {
        for line in [
            "107", "301", "302", "305", "306", "308", "309", "310", "316", "318", "U35",
        ] {
            assert_eq!(bogestra_route_type(Some(line)), RouteType::Tramway);
        }
        assert_eq!(bogestra_route_type(Some(" U35 ")), RouteType::Tramway);
    }

    #[test]
    fn remaining_lines_are_buses() {
        for line in [Some("300"), Some("303"), Some("SB33"), Some("NE1"), None] {
            assert_eq!(bogestra_route_type(line), RouteType::Bus);
        }
    }

    #[test]
    fn matches_only_bogestra_agency() {
        let ids = HashSet::from(["bogestra"]);
        assert!(is_bogestra_bus_agency(Some("bogestra"), &ids, false));
        assert!(!is_bogestra_bus_agency(Some("other"), &ids, false));
        assert!(!is_bogestra_bus_agency(None, &ids, false));
        assert!(is_bogestra_bus_agency(None, &ids, true));
        assert!(!is_bogestra_bus_agency(Some("other"), &ids, true));
    }
}
