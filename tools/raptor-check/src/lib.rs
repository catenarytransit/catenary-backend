//! Compile the production routing modules without OSR, Postgres or GTFS imports.
#[path = "../../../src/catenaryconfig.rs"]
pub mod catenaryconfig;
#[path = "../../../src/routing_common/mmap_residency.rs"]
pub mod mmap_residency;
#[path = "../../../src/routing_common/timetable_mmap.rs"]
pub mod timetable_mmap;
#[path = "../../../src/routing_common/dial.rs"]
pub mod dial;
#[path = "../../../src/routing_common/interval_estimate.rs"]
pub mod interval_estimate;
#[path = "../../../src/routing_common/pong.rs"]
pub mod pong;
#[path = "../../../src/routing_common/nigiri_raptor.rs"]
pub mod nigiri_raptor;
#[path = "../../../src/routing_common/realtime_overlay.rs"]
pub mod realtime_overlay;
#[path = "../../../src/routing_common/realtime_status.rs"]
pub mod realtime_status;
#[path = "../../../src/routing_common/realtime_region.rs"]
pub mod realtime_region;
#[path = "../../../src/routing_common/realtime_scan.rs"]
pub mod realtime_scan;
#[path = "../../../src/routing_common/nigiri_reconstruct.rs"]
pub mod nigiri_reconstruct;
#[path = "../../../src/routing_common/profile_compact.rs"]
pub mod profile_compact;
#[path = "../../../src/routing_common/profile_compact_reconstruct.rs"]
pub mod profile_compact_reconstruct;
#[path = "../../../src/routing_common/profile_search.rs"]
pub mod profile_search;
#[path = "../../../src/routing_common/raptor_arrive_by.rs"]
pub mod raptor_arrive_by;
#[path = "../../../src/routing_common/raptor_query.rs"]
pub mod raptor_query;
#[path = "../../../src/routing_common/timetable.rs"]
pub mod timetable;
#[path = "../../../src/routing_common/osr_graph_identity.rs"]
pub mod osr_graph_identity;
#[path = "../../../src/routing_common/transfer_optimizer.rs"]
pub mod transfer_optimizer;
#[path = "../../../src/routing_common/transport_index.rs"]
pub mod transport_index;
#[path = "../../../src/routing_common/mode_filter.rs"]
pub mod mode_filter;
#[path = "../../../src/routing_common/routing_index.rs"]
pub mod routing_index;

#[path = "../../../src/routing_common/departure_iterator.rs"]
pub mod departure_iterator;

#[path = "../../../src/routing_common/nearby_departure_index.rs"]
pub mod nearby_departure_index;

pub mod routing_common {
    pub use crate::nearby_departure_index;
    pub use crate::departure_iterator;
    pub use crate::mmap_residency;
    pub use crate::timetable_mmap;
    pub use crate::dial;
    pub use crate::interval_estimate;
    pub use crate::pong;
    pub use crate::nigiri_raptor;
    pub use crate::realtime_overlay;
    pub use crate::realtime_status;
    pub use crate::realtime_region;
    pub use crate::realtime_scan;
    pub use crate::nigiri_reconstruct;
    pub use crate::profile_compact;
    pub use crate::profile_compact_reconstruct;
    pub use crate::profile_search;
    pub use crate::raptor_arrive_by;
    pub use crate::raptor_query;
    pub use crate::timetable;
    pub use crate::transfer_optimizer;
    pub use crate::transport_index;
    pub use crate::mode_filter;
    pub use crate::routing_index;
}

#[cfg(test)]
mod swiss_ab;

#[cfg(test)]
mod departure_ab;
