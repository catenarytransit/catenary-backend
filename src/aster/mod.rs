//! Aster is an independent, static-profile street router.
//!
//! The importer copies OSR's directed walking/cycling state graph, reorders it
//! with InertialFlowCutter, and writes immutable, memory-mapped CSR arrays.
//! Queries use partition-local labels and never invoke OSR or transit code.
//! See `README.md` for the file contract, importer, and experiment instructions.

pub mod bicycle;
pub mod graph;
pub mod import;
pub mod matching;
pub mod search;

#[cfg(test)]
mod tests;

pub use bicycle::{
    BicycleConnector, BicycleMode, BicycleOptions, BicycleRoute, BicycleRouter, BicycleSeed,
    BicycleStep, BicycleTarget, BicycleWorkspace,
};
pub use graph::{
    Arc, ArcId, Graph, GraphBundle, Metadata, Node, NodeId, ProfileStorageInfo, StorageInfo,
    load_graph, pack_graphs,
};
pub use matching::{
    Coordinate, MatchOptions, MatchedLocation, PreparedCandidate, PreparedLocation, PreparedRole,
    match_coordinate, route_coordinates, route_coordinates_one_to_many, route_prepared_one_to_many,
};
pub use search::{
    Algorithm, Direction, Route, SearchOptions, SearchStats, SearchWorkspace, Seed, Target,
    search_one_to_many, search_point_to_point,
};
