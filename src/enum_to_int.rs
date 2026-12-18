use gtfs_rapide::BikesAllowedType;
use gtfs_rapide::ContinuousPickupDropOff;
use gtfs_rapide::LocationType;
use gtfs_rapide::RouteType;
use gtfs_rapide::TimepointType;

pub fn location_type_conversion(input: &LocationType) -> i16 {
    match input {
        LocationType::StopPoint => 0,
        LocationType::StopArea => 1,
        LocationType::StationEntrance => 2,
        LocationType::GenericNode => 3,
        LocationType::BoardingArea => 4,
        LocationType::Unknown(i) => *i,
    }
}

pub fn route_type_to_int(input: &RouteType) -> i16 {
    match input {
        RouteType::Tramway => 0,
        RouteType::Subway => 1,
        RouteType::Rail => 2,
        RouteType::Bus => 3,
        RouteType::Ferry => 4,
        RouteType::CableCar => 5,
        RouteType::Gondola => 6,
        RouteType::Funicular => 7,
        RouteType::Extended(extended) => legacy_route_code(*extended as i16),
        RouteType::Other(i) => legacy_route_code(*i),
    }
}

pub fn availability_to_int(input: &gtfs_rapide::Availability) -> i16 {
    match input {
        gtfs_rapide::Availability::Available => 1,
        gtfs_rapide::Availability::NotAvailable => 2,
        gtfs_rapide::Availability::Unknown(unknown) => *unknown,
        gtfs_rapide::Availability::InformationNotAvailable => 0,
    }
}

pub fn timepoint_to_bool(timepoint: &TimepointType) -> bool {
    match timepoint {
        TimepointType::Exact => true,
        TimepointType::Approximate => false,
    }
}

pub fn pickup_dropoff_to_i16(x: &gtfs_rapide::PickupDropOffType) -> i16 {
    match x {
        gtfs_rapide::PickupDropOffType::Regular => 0,
        gtfs_rapide::PickupDropOffType::NotAvailable => 1,
        gtfs_rapide::PickupDropOffType::ArrangeByPhone => 2,
        gtfs_rapide::PickupDropOffType::CoordinateWithDriver => 3,
        gtfs_rapide::PickupDropOffType::Unknown(x) => *x,
    }
}

pub fn continuous_pickup_drop_off_to_i16(x: &ContinuousPickupDropOff) -> i16 {
    match x {
        ContinuousPickupDropOff::Continuous => 0,
        ContinuousPickupDropOff::NotAvailable => 1,
        ContinuousPickupDropOff::ArrangeByPhone => 2,
        ContinuousPickupDropOff::CoordinateWithDriver => 3,
        ContinuousPickupDropOff::Unknown(x) => *x,
    }
}

pub fn bikes_allowed_to_int(bikes_allowed: &BikesAllowedType) -> i16 {
    match bikes_allowed {
        BikesAllowedType::NoBikeInfo => 0,
        BikesAllowedType::AtLeastOneBike => 1,
        BikesAllowedType::NoBikesAllowed => 2,
        BikesAllowedType::Unknown(unknown) => *unknown,
    }
}

// gtfs-structures 0.52 preserves extended codes. Keep our existing database and
// routing mode semantics from 0.46, including the separate coach category.
fn legacy_route_code(code: i16) -> i16 {
    match code / 100 {
        1 => 2,
        2 => 200,
        4 => 1,
        7 | 8 => 3,
        9 => 0,
        10 | 12 => 4,
        11 => 1100,
        13 => 6,
        14 => 7,
        15 => 1500,
        _ => code,
    }
}

#[cfg(test)]
mod gtfs_052_tests {
    use super::*;
    use gtfs_rapide::ExtendedRouteType;

    #[test]
    fn extended_modes_keep_existing_routing_codes() {
        for (mode, expected) in [
            (ExtendedRouteType::HighSpeedRail, 2),
            (ExtendedRouteType::Metro, 1),
            (ExtendedRouteType::InternationalCoach, 200),
            (ExtendedRouteType::RegionalBus, 3),
            (ExtendedRouteType::Tram, 0),
            (ExtendedRouteType::Ferry, 4),
            (ExtendedRouteType::Air, 1100),
            (ExtendedRouteType::Taxi, 1500),
        ] {
            assert_eq!(route_type_to_int(&RouteType::Extended(mode)), expected);
        }
        assert_eq!(route_type_to_int(&RouteType::Other(1777)), 1777);
    }
}
