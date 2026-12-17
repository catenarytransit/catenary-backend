//! Compact stop-radius index over a pinned Gentian timetable generation.
//! Only location IDs are stored (4 bytes per served location), not coordinates.
//! This prototype is built once per process; a future sidecar can mmap the
//! sorted IDs directly. The latitude band is conservative, followed by an
//! exact great-circle distance test (including across the antimeridian).
use crate::routing_common::timetable::{LocationIdx, ZeroCopyTimetable};
use crate::routing_common::departure_iterator::{departures, DepartureQuery, StopDeparture};
use crate::routing_common::timetable::{DayIdx, TransportIdx};

const EARTH_RADIUS: f64 = 6_371_000.0;

fn valid(lat: f64, lon: f64) -> bool {
    (-90.0..=90.0).contains(&lat) && (-180.0..=180.0).contains(&lon)
}

pub fn distance_meters(a_lat: f64, a_lon: f64, b_lat: f64, b_lon: f64) -> f64 {
    let dlat = (b_lat - a_lat).to_radians();
    let dlon = (b_lon - a_lon).to_radians();
    let h = (dlat * 0.5).sin().powi(2)
        + a_lat.to_radians().cos() * b_lat.to_radians().cos()
            * (dlon * 0.5).sin().powi(2);
    2.0 * EARTH_RADIUS * h.clamp(0.0, 1.0).sqrt().asin()
}

/// Reference the exact timetable view for the lifetime of this index.
/// Prevents accidentally reusing location IDs with a new generation.
pub struct NearbyStopIndex<'a, 'data> {
    tt: &'a ZeroCopyTimetable<'data>,
    by_latitude: Vec<LocationIdx>,
}

impl<'a, 'data> NearbyStopIndex<'a, 'data> {
    pub fn new(tt: &'a ZeroCopyTimetable<'data>) -> Self {
        let mut by_latitude: Vec<_> = tt.coordinates().iter().enumerate()
            .filter_map(|(i, c)| {
                let id = LocationIdx(i as u32);
                (valid(f64::from(c.lat), f64::from(c.lon)) && !tt.routes_at(id).is_empty())
                    .then_some(id)
            }).collect();
        by_latitude.sort_unstable_by(|a, b| {
            tt.coordinates()[a.idx()].lat.total_cmp(&tt.coordinates()[b.idx()].lat)
                .then_with(|| a.0.cmp(&b.0))
        });
        Self { tt, by_latitude }
    }

    pub fn len(&self) -> usize { self.by_latitude.len() }
    pub fn is_empty(&self) -> bool { self.by_latitude.is_empty() }
    pub fn index_bytes(&self) -> usize {
        self.by_latitude.capacity() * std::mem::size_of::<LocationIdx>()
    }

    pub fn within_radius(&self, lat: f64, lon: f64, radius: f64) -> Vec<LocationIdx> {
        if !valid(lat, lon) || !radius.is_finite() || radius < 0.0 {
            return Vec::new();
        }
        let delta = (radius / EARTH_RADIUS).to_degrees() + 1e-9;
        let coord = |id: &LocationIdx| self.tt.coordinates()[id.idx()];
        let from = self.by_latitude.partition_point(|id| f64::from(coord(id).lat) < lat - delta);
        let to = self.by_latitude.partition_point(|id| f64::from(coord(id).lat) <= lat + delta);
        let mut result: Vec<_> = self.by_latitude[from..to].iter().copied()
            .filter(|id| {
                let c = coord(id);
                distance_meters(lat, lon, f64::from(c.lat), f64::from(c.lon)) <= radius
            }).collect();
        result.sort_unstable_by_key(|id| id.0);
        result
    }

    /// Chronologically merged events across all served stops in the radius.
    /// This is a raw scheduled-event kernel, not Birch's grouped response.
    pub fn departures(
        &self, lat: f64, lon: f64, radius: f64, q: DepartureQuery,
        allow: impl Fn(TransportIdx, DayIdx) -> bool,
    ) -> Vec<StopDeparture> {
        let locations = self.within_radius(lat, lon, radius);
        departures(self.tt, &locations, q, allow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distance_wraps_antimeridian_and_handles_poles() {
        assert_eq!(distance_meters(47.0, 8.0, 47.0, 8.0), 0.0);
        assert!(distance_meters(0.0, 179.999, 0.0, -179.999) < 225.0);
        assert!(distance_meters(90.0, 0.0, 90.0, 179.0) < 0.001);
        assert!((distance_meters(0.0, 0.0, 1.0, 0.0) - 111_194.9).abs() < 1.0);
    }
}
