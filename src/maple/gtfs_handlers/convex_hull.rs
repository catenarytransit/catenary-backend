use geo::ConvexHull;
use geo::Coord;
use geo::coord;

//graham scan
pub fn convex_hull(input: &Vec<(f64, f64)>) -> geo::Polygon {
    let pnts = input
        .iter()
        .filter(|point| catenary::is_valid_gtfs_coordinate(point.0, point.1))
        .map(|xi| coord! {x: xi.0, y: xi.1})
        .collect::<Vec<Coord>>();

    let multipoint = geo::MultiPoint::from(pnts.into_iter().collect::<Vec<_>>());

    let hull = multipoint.convex_hull();

    hull
}
