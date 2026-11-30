//! Exercise Gentian's production transfer pipeline without compiling its
//! unrelated database, HTTP service, and GTFS ingestion dependencies.
extern crate self as catenary;

#[path = "../../../src/routing_common/mmap_residency.rs"]
pub mod mmap_residency;
#[path = "../../../src/routing_common/osr_graph_identity.rs"]
pub mod osr_graph_identity;
#[path = "../../../src/routing_common/timetable.rs"]
pub mod timetable;
#[path = "../../../src/routing_common/timetable_mmap.rs"]
pub mod timetable_mmap;

pub mod routing_common {
    pub use crate::{mmap_residency, osr_graph_identity, timetable, timetable_mmap};

    pub mod route_manager {
        /// Same serialized platform hints accepted by the production route
        /// manager. Its remaining service/database state is irrelevant here.
        #[derive(Clone, Default, Debug, serde::Serialize, serde::Deserialize)]
        pub struct PlatformStopMeta {
            pub platform_code: String,
            pub route_names: Vec<String>,
        }
    }
}

#[path = "../../../src/gentian/avens.rs"]
pub mod avens;
#[path = "../../../src/gentian/build_generation.rs"]
pub mod build_generation;
#[path = "../../../src/gentian/footpath_benchmark.rs"]
pub mod footpath_benchmark;
#[path = "../../../src/gentian/footpath_runs.rs"]
pub mod footpath_runs;
#[path = "../../../src/gentian/footpaths.rs"]
pub mod footpaths;
#[path = "../../../src/gentian/transfer_matching.rs"]
pub mod transfer_matching;
