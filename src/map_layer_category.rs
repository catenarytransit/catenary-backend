//! Single source of truth for which map layer a stored GTFS route type belongs to.
//!
//! Route types are the normalised values stored in Postgres (see `enum_to_int`).
//! Every map-facing endpoint (shape tiles, stop tiles, realtime vehicles) must
//! agree on this mapping. `Other` is a catch-all: any route type that is not
//! explicitly claimed by another layer ends up there.

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MapLayerCategory {
    Rail,
    Metro,
    Bus,
    Coach,
    Other,
}

/// Intercity rail.
pub const RAIL_ROUTE_TYPES: &[i16] = &[2];
/// Metro / tram / light rail: tram, subway, cable tram, funicular, monorail.
pub const METRO_ROUTE_TYPES: &[i16] = &[0, 1, 5, 7, 12];
/// Local buses: bus, trolleybus.
pub const BUS_ROUTE_TYPES: &[i16] = &[3, 11];
/// Coach (GTFS extended 200).
pub const COACH_ROUTE_TYPES: &[i16] = &[200];

impl MapLayerCategory {
    pub fn from_route_type(route_type: i16) -> Self {
        match route_type {
            2 => Self::Rail,
            0 | 1 | 5 | 7 | 12 => Self::Metro,
            3 | 11 => Self::Bus,
            200 => Self::Coach,
            _ => Self::Other,
        }
    }

    /// Route types explicitly owned by this layer. `Other` has none, because it
    /// is defined as "everything else"; use [`Self::contains`] or
    /// [`Self::sql_predicate`] instead.
    pub fn explicit_route_types(self) -> &'static [i16] {
        match self {
            Self::Rail => RAIL_ROUTE_TYPES,
            Self::Metro => METRO_ROUTE_TYPES,
            Self::Bus => BUS_ROUTE_TYPES,
            Self::Coach => COACH_ROUTE_TYPES,
            Self::Other => &[],
        }
    }

    pub fn contains(self, route_type: i16) -> bool {
        Self::from_route_type(route_type) == self
    }

    /// SQL predicate over a scalar `smallint` column.
    pub fn sql_predicate(self, column: &str) -> String {
        match self {
            Self::Other => format!("{column} NOT IN ({})", Self::claimed_list()),
            _ => format!("{column} IN ({})", join(self.explicit_route_types())),
        }
    }

    /// SQL predicate over `smallint[]` columns (stop tiles): true when any element
    /// of the array belongs to this layer.
    pub fn sql_array_predicate(self, column: &str) -> String {
        match self {
            Self::Other => format!(
                "EXISTS (SELECT 1 FROM unnest({column}) AS rt WHERE rt NOT IN ({}))",
                Self::claimed_list()
            ),
            _ => {
                let list = join(self.explicit_route_types());
                format!("ARRAY[{list}]::smallint[] && {column}::smallint[]")
            }
        }
    }

    /// Order matters: the partial index `shapes_linestring_other` (migration
    /// 2026-11-29-120000_shapes_coach_and_other_indexes) uses this exact list, and
    /// Postgres only uses a partial index when the query implies its predicate.
    fn claimed_list() -> String {
        let all: Vec<i16> = [
            RAIL_ROUTE_TYPES,
            METRO_ROUTE_TYPES,
            BUS_ROUTE_TYPES,
            COACH_ROUTE_TYPES,
        ]
        .concat();
        join(&all)
    }
}

fn join(types: &[i16]) -> String {
    types
        .iter()
        .map(|t| t.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_every_stored_route_type() {
        use MapLayerCategory::*;
        for (rt, expected) in [
            (0, Metro),
            (1, Metro),
            (2, Rail),
            (3, Bus),
            (4, Other),
            (5, Metro),
            (6, Other),
            (7, Metro),
            (11, Bus),
            (12, Metro),
            (200, Coach),
            (1100, Other),
            (1500, Other),
            (1700, Other),
            (1702, Other),
            (9999, Other),
            (-1, Other),
        ] {
            assert_eq!(MapLayerCategory::from_route_type(rt), expected, "{rt}");
        }
    }

    #[test]
    fn sql_predicates_are_consistent() {
        assert_eq!(
            MapLayerCategory::Coach.sql_predicate("route_type"),
            "route_type IN (200)"
        );
        assert_eq!(
            MapLayerCategory::Other.sql_predicate("route_type"),
            "route_type NOT IN (2,0,1,5,7,12,3,11,200)"
        );
        assert!(
            MapLayerCategory::Bus
                .sql_array_predicate("route_types")
                .contains("ARRAY[3,11]")
        );
    }
}
