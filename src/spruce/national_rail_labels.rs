//! Display-only labels for UK National Rail map vehicles and trajectories.
//! National Rail routes use ATOC operator IDs; the public labels below are
//! deliberately distinct from route IDs, trip headcodes and agency names.

const NATIONAL_RAIL: &str = "nationalrailuk";

pub(super) fn operator_label(
    chateau: &str,
    route_type: i32,
    agency_id: Option<&str>,
) -> Option<&'static str> {
    if chateau != NATIONAL_RAIL || route_type != 2 {
        return None;
    }

    Some(match agency_id? {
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

// Trajectories do not carry an agency ID. nationalrail-gtfs generates
// ATOC_origin route IDs and ATOC-NAMEDLINE IDs for named services.
fn trajectory_agency_id(route_id: Option<&str>) -> Option<&str> {
    let (agency, suffix) = route_id?.split_once(['_', '-'])?;
    (!suffix.is_empty()).then_some(agency)
}

pub(super) fn apply_trajectory_label(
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

    let agency = trajectory_agency_id(route_id);
    if let Some(label) = operator_label(chateau, route_type, agency) {
        *short_name = Some(label.to_owned());
        *display_name = label.to_owned();
    } else if matches!(
        agency,
        Some("LO" | "XR" | "EL" | "ME" | "TW" | "LT" | "HX" | "GX" | "IL")
    ) {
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
            assert_eq!(operator_label(NATIONAL_RAIL, 2, Some(agency)), Some(label));
        }
    }

    #[test]
    fn only_known_national_rail_train_operators_are_overridden() {
        for agency in ["LO", "XR", "EL", "ME", "TW", "LT", "HX", "GX", "IL", "ZZ", ""] {
            assert_eq!(operator_label(NATIONAL_RAIL, 2, Some(agency)), None);
        }
        assert_eq!(operator_label(NATIONAL_RAIL, 2, None), None);
        assert_eq!(operator_label("schweiz", 2, Some("GW")), None);
        for route_type in [0, 1, 3, 4, 200] {
            assert_eq!(operator_label(NATIONAL_RAIL, route_type, Some("GW")), None);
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
            apply_trajectory_label(NATIONAL_RAIL, 2, Some(id), &mut short, Some(name), &mut display);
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
            apply_trajectory_label(chateau, route_type, route_id, &mut short, Some("Long"), &mut display);
            assert_eq!(short.as_deref(), Some("Original"));
            assert_eq!(display, "Original display");
        }
    }
}
