/// Content fingerprints for the published authoritative snapshot, not feed-header timestamps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChateauRealtimeRevision {
    pub trip_updates: u64,
    pub vehicle_positions: u64,
    pub alerts: u64,
}
