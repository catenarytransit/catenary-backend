pub mod coach_route_overrides;
pub mod colour_correction;
pub mod convex_hull;
pub mod fix_files;
pub mod flatten;
pub mod gtfs_de_cleanup;
pub mod hull_from_gtfs;
mod ocean_exclusions;
pub mod remove_agencies;
pub mod rename_route_labels;
pub mod route_file_fixer;
pub mod shape_colour_calculator;
pub mod stops_associated_items;

// Regenerate existing static feeds to populate rail_shape_segments.
pub const MAPLE_INGESTION_VERSION: i32 = 21;
