//! A separate, versioned resident snapshot format for processed Aspen data.
//!
//! Mutable processing and the legacy RPC types remain in `aspen_dataset`.
//! Conversion consumes the input: compressed snapshots retain no expanded trip
//! or stop vectors. Non-trip metadata is moved without recompression.
#[path = "compressed_aspen_dataset/columns.rs"]
mod columns;
#[path = "compressed_aspen_dataset/legacy_trips.rs"]
mod legacy_trips;
#[path = "compressed_aspen_dataset/trips.rs"]
mod trips;

use crate::aspen::lib::ChateauRealtimeRevision;
use crate::aspen_dataset::*;
use std::collections::BTreeMap;
use std::hash::Hasher;

fn content_revision<T: Serialize>(value: &T, fallback: u64) -> u64 {
    struct HashWriter(std::collections::hash_map::DefaultHasher);
    impl std::io::Write for HashWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.write(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = HashWriter(Default::default());
    // Hash normalized content without allocating an expanded serialized snapshot.
    if serde_json::to_writer(&mut writer, value).is_ok() {
        writer.0.finish()
    } else {
        fallback
    }
}
use ahash::AHashMap;
use compact_str::CompactString;
use ecow::EcoString;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, OnceLock};
pub use trips::{
    CompressedTripUpdates, RawTripRef, StopTimeEventRef, StopTimeUpdateRef, TripUpdateRef,
};

/// Explicit wire version, independent of AspenisedData and CompactFeedMessageV2.
/// Append future versions; do not change V1's serialized field order or encodings.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CompressedAspenisedData {
    V1(Box<AspenSnapshotV1>),
    V2(Box<AspenSnapshotV2>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AspenSnapshotV1 {
    metadata: AspenMetadata,
    trips: legacy_trips::CompressedTripUpdates,
    // Lazy compatibility conversion; skipped in old V1 bincode layout.
    #[serde(skip, default)]
    upgraded: OnceLock<CompressedTripUpdates>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AspenSnapshotV2 {
    metadata: AspenMetadata,
    trips: CompressedTripUpdates,
}

/// All non-trip data, moved from the ordinary dataset. Cache serialization keeps
/// the same skip/default rules as AspenisedData; compression itself retains caches.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AspenMetadata {
    pub vehicle_positions: AHashMap<String, AspenisedVehiclePosition>,
    pub vehicle_routes_cache: AHashMap<String, AspenisedVehicleRouteCache>,
    pub vehicle_routes_cache_hash: u64,
    pub vehicle_label_to_gtfs_id: AHashMap<String, String>,
    pub trip_updates_lookup_by_trip_id_to_trip_update_ids:
        AHashMap<CompactString, Vec<CompactString>>,
    pub trip_updates_lookup_by_route_id_to_trip_update_ids:
        AHashMap<CompactString, Vec<CompactString>>,
    pub vehicle_positions_rtree_by_route_type:
        AHashMap<i16, rstar::RTree<AspenisedVehiclePositionBBox>>,
    pub aspenised_alerts: Arc<AHashMap<Arc<str>, AspenisedAlert>>,
    pub impacted_routes_alerts: AHashMap<CompactString, Box<[Arc<str>]>>,
    pub impacted_stops_alerts: AHashMap<CompactString, Box<[Arc<str>]>>,
    pub impacted_trips_alerts: AHashMap<CompactString, Box<[Arc<str>]>>,
    pub trip_id_to_vehicle_gtfs_rt_id: AHashMap<String, Vec<String>>,
    pub last_updated_time_ms: u64,
    #[serde(skip, default)]
    pub tracking_revision: Option<ChateauRealtimeRevision>,
    // Old persisted snapshots may contain the historical entity-keyed index.
    #[serde(skip, default)]
    tracking_index: OnceLock<AHashMap<String, Vec<String>>>,
    #[serde(skip, default)]
    tracking_descriptor_index: OnceLock<AHashMap<String, Vec<String>>>,
    #[serde(skip, default = "ItineraryPatternInternalCache::new")]
    pub itinerary_pattern_internal_cache: ItineraryPatternInternalCache,
    #[serde(skip, default = "CompressedTripInternalCache::new")]
    pub compressed_trip_internal_cache: CompressedTripInternalCache,
    pub stop_id_to_stop: AHashMap<CompactString, AspenisedStop>,
    pub shape_id_to_shape: AHashMap<CompactString, Option<EcoString>>,
    pub trip_modifications: AHashMap<CompactString, AspenisedTripModification>,
    pub trip_id_to_trip_modification_ids: AHashMap<CompactString, Vec<EcoString>>,
    pub stop_id_to_trip_modification_ids: AHashMap<CompactString, Vec<EcoString>>,
    pub stop_id_to_non_scheduled_trip_ids: AHashMap<CompactString, Vec<EcoString>>,
    pub stop_id_to_parent_id: AHashMap<CompactString, CompactString>,
    pub parent_id_to_children_ids: AHashMap<CompactString, Vec<CompactString>>,
}

impl From<AspenisedData> for CompressedAspenisedData {
    fn from(data: AspenisedData) -> Self {
        let AspenisedData {
            trip_updates,
            vehicle_positions,
            vehicle_routes_cache,
            vehicle_routes_cache_hash,
            vehicle_label_to_gtfs_id,
            trip_updates_lookup_by_trip_id_to_trip_update_ids,
            trip_updates_lookup_by_route_id_to_trip_update_ids,
            vehicle_positions_rtree_by_route_type,
            aspenised_alerts,
            impacted_routes_alerts,
            impacted_stops_alerts,
            impacted_trips_alerts,
            mut trip_id_to_vehicle_gtfs_rt_id,
            last_updated_time_ms,
            itinerary_pattern_internal_cache,
            compressed_trip_internal_cache,
            stop_id_to_stop,
            shape_id_to_shape,
            trip_modifications,
            trip_id_to_trip_modification_ids,
            stop_id_to_trip_modification_ids,
            stop_id_to_non_scheduled_trip_ids,
            stop_id_to_parent_id,
            parent_id_to_children_ids,
        } = data;
        trip_id_to_vehicle_gtfs_rt_id.clear();
        for (entity, vehicle) in &vehicle_positions {
            if let Some(trip) = vehicle.trip.as_ref().and_then(|t| t.trip_id.as_ref()) {
                trip_id_to_vehicle_gtfs_rt_id
                    .entry(trip.clone())
                    .or_default()
                    .push(entity.clone());
            }
        }
        let tracking_revision = ChateauRealtimeRevision {
            trip_updates: content_revision(
                &trip_updates
                    .iter()
                    .map(|(id, update)| {
                        (
                            id,
                            (
                                &update.trip,
                                &update.stop_time_update,
                                update.delay,
                                update.timestamp,
                            ),
                        )
                    })
                    .collect::<BTreeMap<_, _>>(),
                last_updated_time_ms,
            ),
            vehicle_positions: content_revision(
                &vehicle_positions.iter().collect::<BTreeMap<_, _>>(),
                last_updated_time_ms,
            ),
            alerts: content_revision(
                &aspenised_alerts.iter().collect::<BTreeMap<_, _>>(),
                last_updated_time_ms,
            ),
        };
        Self::V2(Box::new(AspenSnapshotV2 {
            trips: trip_updates.into(),
            metadata: AspenMetadata {
                vehicle_positions,
                vehicle_routes_cache,
                vehicle_routes_cache_hash,
                vehicle_label_to_gtfs_id,
                trip_updates_lookup_by_trip_id_to_trip_update_ids,
                trip_updates_lookup_by_route_id_to_trip_update_ids,
                vehicle_positions_rtree_by_route_type,
                aspenised_alerts,
                impacted_routes_alerts,
                impacted_stops_alerts,
                impacted_trips_alerts,
                trip_id_to_vehicle_gtfs_rt_id,
                last_updated_time_ms,
                tracking_revision: Some(tracking_revision),
                tracking_index: OnceLock::new(),
                tracking_descriptor_index: OnceLock::new(),
                itinerary_pattern_internal_cache,
                compressed_trip_internal_cache,
                stop_id_to_stop,
                shape_id_to_shape,
                trip_modifications,
                trip_id_to_trip_modification_ids,
                stop_id_to_trip_modification_ids,
                stop_id_to_non_scheduled_trip_ids,
                stop_id_to_parent_id,
                parent_id_to_children_ids,
            },
        }))
    }
}

impl AspenMetadata {
    pub fn tracking_revision(&self) -> ChateauRealtimeRevision {
        self.tracking_revision.unwrap_or(ChateauRealtimeRevision {
            trip_updates: self.last_updated_time_ms,
            vehicle_positions: self.last_updated_time_ms,
            alerts: self.last_updated_time_ms,
        })
    }

    pub fn tracking_trip_index(&self) -> &AHashMap<String, Vec<String>> {
        if self.tracking_revision.is_some() {
            return &self.trip_id_to_vehicle_gtfs_rt_id;
        }
        self.tracking_index.get_or_init(|| {
            let mut index = AHashMap::<String, Vec<String>>::new();
            for (entity, vehicle) in &self.vehicle_positions {
                if let Some(trip) = vehicle.trip.as_ref().and_then(|t| t.trip_id.as_ref()) {
                    index.entry(trip.clone()).or_default().push(entity.clone());
                }
            }
            index
        })
    }

    pub fn tracking_descriptor_index(&self) -> &AHashMap<String, Vec<String>> {
        self.tracking_descriptor_index.get_or_init(|| {
            let mut index = AHashMap::<String, Vec<String>>::new();
            for (entity, vehicle) in &self.vehicle_positions {
                if let Some(descriptor) = &vehicle.vehicle {
                    if let Some(id) = &descriptor.id {
                        index.entry(id.clone()).or_default().push(entity.clone());
                    }
                    if let Some(label) = &descriptor.label {
                        if Some(label) != descriptor.id.as_ref() {
                            index.entry(label.clone()).or_default().push(entity.clone());
                        }
                    }
                }
            }
            index
        })
    }

    fn into_expanded(
        self,
        trip_updates: AHashMap<CompactString, AspenisedTripUpdate>,
    ) -> AspenisedData {
        let Self {
            vehicle_positions,
            vehicle_routes_cache,
            vehicle_routes_cache_hash,
            vehicle_label_to_gtfs_id,
            trip_updates_lookup_by_trip_id_to_trip_update_ids,
            trip_updates_lookup_by_route_id_to_trip_update_ids,
            vehicle_positions_rtree_by_route_type,
            aspenised_alerts,
            impacted_routes_alerts,
            impacted_stops_alerts,
            impacted_trips_alerts,
            trip_id_to_vehicle_gtfs_rt_id,
            last_updated_time_ms,
            itinerary_pattern_internal_cache,
            compressed_trip_internal_cache,
            stop_id_to_stop,
            shape_id_to_shape,
            trip_modifications,
            trip_id_to_trip_modification_ids,
            stop_id_to_trip_modification_ids,
            stop_id_to_non_scheduled_trip_ids,
            stop_id_to_parent_id,
            parent_id_to_children_ids,
            tracking_revision: _,
            tracking_index: _,
            tracking_descriptor_index: _,
        } = self;
        AspenisedData {
            trip_updates,
            vehicle_positions,
            vehicle_routes_cache,
            vehicle_routes_cache_hash,
            vehicle_label_to_gtfs_id,
            trip_updates_lookup_by_trip_id_to_trip_update_ids,
            trip_updates_lookup_by_route_id_to_trip_update_ids,
            vehicle_positions_rtree_by_route_type,
            aspenised_alerts,
            impacted_routes_alerts,
            impacted_stops_alerts,
            impacted_trips_alerts,
            trip_id_to_vehicle_gtfs_rt_id,
            last_updated_time_ms,
            itinerary_pattern_internal_cache,
            compressed_trip_internal_cache,
            stop_id_to_stop,
            shape_id_to_shape,
            trip_modifications,
            trip_id_to_trip_modification_ids,
            stop_id_to_trip_modification_ids,
            stop_id_to_non_scheduled_trip_ids,
            stop_id_to_parent_id,
            parent_id_to_children_ids,
        }
    }
}

impl CompressedAspenisedData {
    pub fn trip_updates(&self) -> &CompressedTripUpdates {
        match self {
            Self::V1(snapshot) => snapshot
                .upgraded
                .get_or_init(|| snapshot.trips.to_expanded().into()),
            Self::V2(snapshot) => &snapshot.trips,
        }
    }

    pub fn metadata(&self) -> &AspenMetadata {
        match self {
            Self::V1(snapshot) => &snapshot.metadata,
            Self::V2(snapshot) => &snapshot.metadata,
        }
    }

    /// Expand only at an existing API boundary. Normal reads should use views.
    pub fn to_expanded(&self) -> AspenisedData {
        self.metadata()
            .clone()
            .into_expanded(self.trip_updates().to_expanded())
    }

    /// Moves all non-trip metadata back, expanding only the compressed trip table.
    pub fn into_expanded(self) -> AspenisedData {
        match self {
            Self::V1(snapshot) => snapshot
                .metadata
                .into_expanded(snapshot.trips.to_expanded()),
            Self::V2(snapshot) => snapshot
                .metadata
                .into_expanded(snapshot.trips.to_expanded()),
        }
    }
}

impl AspenisedData {
    pub fn into_compressed(self) -> CompressedAspenisedData {
        self.into()
    }
}

#[cfg(test)]
#[path = "compressed_aspen_dataset/tests.rs"]
mod tests;
