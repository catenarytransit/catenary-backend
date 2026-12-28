//! Display-only labels for UK National Rail live vehicles and trajectories.
//! Shared by Spruce and the Birch route-cache endpoints used by map clients.
//! National Rail routes use ATOC operator IDs; the public labels below are
//! deliberately distinct from route IDs, trip headcodes and agency names.

const NATIONAL_RAIL: &str = "nationalrailuk";

fn operator_shorthand(agency_id: &str) -> Option<&'static str> {
    Some(match agency_id.trim() {
        "GW" | "GWR" => "GWR",
        "SW" => "SW",
        "VT" => "Avanti",
        "WR" | "WCR" => "WCR",
        "SE" => "Southeastern",
        "SN" => "Southern",
        "AW" => "TfW",
        "CC" => "c2c",
        "CH" => "Chiltern",
        "CS" => "Cal Sleeper",
        "EM" => "EMR",
        "GC" => "Grand Central",
        "GN" => "GN",
        "GR" => "LNER",
        "HT" => "Hull Trains",
        "LD" => "Lumo",
        "LE" => "GA",
        "LM" => "WMR/LNR",
        "NT" => "Northern",
        "SR" => "ScotRail",
        "TL" => "Thameslink",
        "TP" => "TPE",
        "XC" => "CrossCountry",
        // Unknown operators and named urban/airport lines keep their names.
        _ => return None,
    })
}

// nationalrail-gtfs generates ATOC_origin route IDs and ATOC-NAMEDLINE
// IDs for named services. Trajectories do not carry a separate agency ID.
fn route_agency_id(route_id: Option<&str>) -> Option<&str> {
    let (agency, suffix) = route_id?.split_once(['_', '-'])?;
    (!suffix.is_empty()).then_some(agency)
}

fn is_named_line(agency_id: Option<&str>) -> bool {
    matches!(
        agency_id.map(str::trim),
        Some("LO" | "XR" | "EL" | "ME" | "TW" | "LT" | "HX" | "GX" | "IL")
    )
}

/// Return the operator-only map label, preserving named urban/airport lines.
/// Prefer agency metadata but recover the known TOC from a generated route ID
/// when the metadata is missing or unrecognised.
fn operator_label(
    chateau: &str,
    route_type: i32,
    agency_id: Option<&str>,
    route_id: Option<&str>,
) -> Option<&'static str> {
    if chateau != NATIONAL_RAIL || route_type != 2 {
        return None;
    }

    let route_agency = route_agency_id(route_id);
    if is_named_line(agency_id) || is_named_line(route_agency) {
        return None;
    }

    agency_id
        .and_then(operator_shorthand)
        .or_else(|| route_agency.and_then(operator_shorthand))
}

/// Rewrite only the map short name, without mutating canonical route metadata.
pub fn map_short_name(
    chateau: &str,
    route_type: i32,
    agency_id: Option<&str>,
    route_id: Option<&str>,
    short_name: Option<String>,
) -> Option<String> {
    operator_label(chateau, route_type, agency_id, route_id)
        .map(str::to_owned)
        .or(short_name)
}

pub fn apply_trajectory_label(
    chateau: &str,
    route_type: i32,
    route_id: Option<&str>,
    short_name: &mut Option<String>,
    long_name: Option<&str>,
    display_name: &mut String,
) {
    if chateau != NATIONAL_RAIL || route_type != 2 {
        return;
    }

    let agency = route_agency_id(route_id);
    if let Some(label) = operator_label(chateau, route_type, None, route_id) {
        *short_name = Some(label.to_owned());
        *display_name = label.to_owned();
    } else if is_named_line(agency) {
        // Named lines frequently have an empty GTFS short name.
        if let Some(name) = short_name
            .as_deref()
            .filter(|name| !name.trim().is_empty())
            .or_else(|| long_name.filter(|name| !name.trim().is_empty()))
        {
            *display_name = name.to_owned();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn national_rail_operator_labels() {
        for (agency, label) in [
            ("GW", "GWR"),
            ("GWR", "GWR"),
            ("SW", "SW"),
            ("VT", "Avanti"),
            ("WR", "WCR"),
            ("WCR", "WCR"),
            ("SE", "Southeastern"),
            ("SN", "Southern"),
            ("GR", "LNER"),
            ("TP", "TPE"),
            ("NT", "Northern"),
        ] {
            assert_eq!(
                operator_label(NATIONAL_RAIL, 2, Some(agency), None),
                Some(label)
            );
        }
    }

    #[test]
    fn only_known_national_rail_train_operators_are_overridden() {
        for agency in ["LO", "XR", "EL", "ME", "TW", "LT", "HX", "GX", "IL", "ZZ", ""] {
            assert_eq!(operator_label(NATIONAL_RAIL, 2, Some(agency), None), None);
        }
        assert_eq!(operator_label(NATIONAL_RAIL, 2, None, None), None);
        assert_eq!(operator_label("schweiz", 2, Some("GW"), Some("GW_1")), None);
        for route_type in [0, 1, 3, 4, 200] {
            assert_eq!(
                operator_label(NATIONAL_RAIL, route_type, Some("GW"), Some("GW_1")),
                None
            );
        }
    }

    #[test]
    fn map_route_cache_and_trajectory_use_the_same_operator_only_label() {
        for (agency, id, expected) in [
            (Some("GW"), "GW_LONDON PADDINGTON", "GWR"),
            (None, "SW_WATERLOO", "SW"),
            (Some(""), "VT_LONDON EUSTON", "Avanti"),
            (Some("unknown"), "SE_LONDON VICTORIA", "Southeastern"),
            (None, "SN_LONDON BRIDGE", "Southern"),
            (None, "WR_CARNFORTH", "WCR"),
        ] {
            let raw_short = Some("Origin to destination".to_owned());
            let map_short = map_short_name(NATIONAL_RAIL, 2, agency, Some(id), raw_short.clone());
            assert_eq!(map_short.as_deref(), Some(expected));

            let mut trajectory_short = raw_short;
            let mut display = id.to_owned();
            apply_trajectory_label(
                NATIONAL_RAIL,
                2,
                Some(id),
                &mut trajectory_short,
                Some("Origin to destination"),
                &mut display,
            );
            assert_eq!(trajectory_short, map_short);
            assert_eq!(display, expected);
        }
    }

    #[test]
    fn map_short_name_preserves_named_lines_and_unrelated_routes() {
        for (chateau, route_type, agency, route_id, original) in [
            (NATIONAL_RAIL, 2, Some("LO"), "LO-LIONESS", "Lioness"),
            (NATIONAL_RAIL, 2, None, "XR-ELIZABETH", "Elizabeth line"),
            (NATIONAL_RAIL, 2, Some("GW"), "HX-HEATHROW", "Heathrow Express"),
            (NATIONAL_RAIL, 3, Some("GW"), "GW_LONDON_BUS", "Rail replacement"),
            (NATIONAL_RAIL, 4, Some("GW"), "GW_LONDON_FERRY", "Ferry"),
            ("schweiz", 2, Some("GW"), "GW_1", "IC 1"),
            (NATIONAL_RAIL, 2, None, "ZZ_1", "Unknown service"),
        ] {
            assert_eq!(
                map_short_name(
                    chateau,
                    route_type,
                    agency,
                    Some(route_id),
                    Some(original.into()),
                )
                .as_deref(),
                Some(original)
            );
        }
    }

    #[test]
    fn generated_trajectory_ids_get_operator_labels() {
        let mut short = Some("".into());
        let mut display = "GW_LONDON PADDINGTON".into();
        apply_trajectory_label(
            NATIONAL_RAIL,
            2,
            Some("GW_LONDON PADDINGTON"),
            &mut short,
            Some("London Paddington to Bristol Temple Meads"),
            &mut display,
        );
        assert_eq!(short.as_deref(), Some("GWR"));
        assert_eq!(display, "GWR");
    }

    #[test]
    fn named_line_trajectories_keep_names() {
        for (id, name) in [
            ("LO-LIONESS", "Lioness line"),
            ("XR-ELIZABETH", "Elizabeth line"),
            ("ME-WIRRAL", "Wirral line"),
            ("HX-HEATHROW", "Heathrow Express"),
            ("GX-GATWICK", "Gatwick Express"),
        ] {
            let mut short = Some("".into());
            let mut display = String::new();
            apply_trajectory_label(
                NATIONAL_RAIL,
                2,
                Some(id),
                &mut short,
                Some(name),
                &mut display,
            );
            assert_eq!(short.as_deref(), Some(""));
            assert_eq!(display, name);
        }
    }

    #[test]
    fn unrelated_trajectories_keep_existing_fields() {
        for (chateau, route_type, route_id) in [
            ("schweiz", 2, Some("GW_1")),
            (NATIONAL_RAIL, 3, Some("GW_1_BUS")),
            (NATIONAL_RAIL, 2, Some("ZZ_1")),
            (NATIONAL_RAIL, 2, Some("GW")),
            (NATIONAL_RAIL, 2, None),
        ] {
            let mut short = Some("Original".into());
            let mut display = "Original display".into();
            apply_trajectory_label(
                chateau,
                route_type,
                route_id,
                &mut short,
                Some("Long"),
                &mut display,
            );
            assert_eq!(short.as_deref(), Some("Original"));
            assert_eq!(display, "Original display");
        }
    }
}
