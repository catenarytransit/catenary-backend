//! Immutable, RAM-only regional realtime snapshot built from chateau overlays.
//!
//! Each independently refreshed chateau owns a compact RealtimeOverlay.
//! A region snapshot *references* those immutable shards via Arc; it never
//! copies event-time arrays, packed stop patterns, or transport records.
//! Callers pin one Arc<RegionRealtimeSnapshot> for the whole route search.
//!
//! A source-scoped pattern ID is not globally unique. Always carry its
//! chateau_slot with the pattern ID, including during RAPTOR reconstruction.
//! A snapshot with missing chateaux is explicitly incomplete and MUST NOT
//! be treated as complete realtime coverage.

use crate::routing_common::dial::SparseAdjacency;
use crate::routing_common::profile_compact::{LowerBoundTopology, RealtimeLowerBoundGraph};
use crate::routing_common::realtime_overlay::{
    RealtimeOverlay, RtEventTimes, RtPatternRef, RtRun, StaticInstance,
};
use crate::routing_common::realtime_status::{RtEventKind, RtRunMetadata, StaticRunStatus};
use crate::routing_common::timetable::{
    DayIdx, LocationIdx, PackedStop, RouteIdx, SourceIdx, TrafficDays, TransportIdx,
    ZeroCopyTimetable,
};

/// Detect whether the static optimistic graph may need realtime shortcuts.
/// Pure delays, skip-only changes and cancellations cannot shorten a path;
/// a new or faster connection is covered by the snapshot's sparse overlay.
fn overlay_may_shortcut(tt: &ZeroCopyTimetable<'_>, overlay: &RealtimeOverlay) -> bool {
    overlay.runs.iter().any(|run| {
        let Some(original) = run.original else {
            return true;
        };
        let Some(route) = tt.transport_route().get(original.transport as usize) else {
            return true;
        };
        let old = tt.stops_on(*route);
        let Some(new) = overlay.stops(tt, run.pattern) else {
            return true;
        };
        if old.len() != new.len() {
            return true;
        }
        for (prev, next) in old.iter().zip(new) {
            if prev.location() != next.location()
                || (!prev.outbound() && next.outbound())
                || (!prev.inbound() && next.inbound())
                || (!prev.wheelchair_in() && next.wheelchair_in())
                || (!prev.wheelchair_out() && next.wheelchair_out())
            {
                return true;
            }
        }
        let Some(static_events) = tt.events_for_transport(TransportIdx(original.transport)) else {
            return true;
        };
        let Some(rt_events) = overlay.event_times(run) else {
            return true;
        };
        (0..new.len() - 1).any(|i| {
            let Some(rt_dep) = rt_events.get(i * 2) else {
                return true;
            };
            let Some(rt_arr) = rt_events.get(i * 2 + 1) else {
                return true;
            };
            let Some(old_dep) = static_events.get(i * 2) else {
                return true;
            };
            let Some(old_arr) = static_events.get(i * 2 + 1) else {
                return true;
            };
            rt_arr.saturating_sub(rt_dep) < i64::from(old_arr.seconds() - old_dep.seconds())
        })
    })
}
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, OnceLock};

/// Identifies a realtime pattern within *one pinned region snapshot*.
/// The slot is an index into RegionRealtimeSnapshot::chateaux.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct RegionRtPattern {
    pub chateau_slot: u32,
    pub pattern: RtPatternRef,
}

/// Run handle scoped to one pinned regional realtime snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct RegionRtRun {
    pub chateau_slot: u32,
    pub run_index: u32,
}

/// Immutable, independently versioned chateau sub-overlay.
#[derive(Clone)]
pub struct ChateauRealtimeShard {
    pub chateau: String,
    pub overlay: Arc<RealtimeOverlay>,
}

// Sparse calendar overrides. The static calendar remains mmap-backed; a set
// bit here clears that day from the effective calendar. Allocate only pages
// containing a suppressed transport and one day mask per affected transport.
const CALENDAR_PAGE_SIZE: usize = 256;
const NO_CALENDAR: u32 = u32::MAX;

#[derive(Default)]
struct SuppressedCalendars {
    pages: Vec<Option<Box<[u32; CALENDAR_PAGE_SIZE]>>>,
    days: Vec<TrafficDays>,
    routes: Vec<bool>,
    count: usize,
}

impl SuppressedCalendars {
    fn build(
        tt: &ZeroCopyTimetable<'_>,
        instances: &BTreeSet<StaticInstance>,
    ) -> Result<Self, RegionSnapshotError> {
        if instances.is_empty() {
            return Ok(Self::default());
        }
        let mut out = Self {
            pages: (0..tt.transport_route().len().div_ceil(CALENDAR_PAGE_SIZE))
                .map(|_| None)
                .collect(),
            days: Vec::new(),
            routes: vec![false; tt.route_transport_ranges().len()],
            count: instances.len(),
        };
        for instance in instances {
            let transport = instance.transport as usize;
            let route = tt
                .transport_route()
                .get(transport)
                .ok_or(RegionSnapshotError::InvalidPattern)?;
            if u32::from(instance.day) >= tt.header().day_count {
                return Err(RegionSnapshotError::InvalidPattern);
            }
            out.routes[route.idx()] = true;
            let page = out.pages[transport / CALENDAR_PAGE_SIZE]
                .get_or_insert_with(|| Box::new([NO_CALENDAR; CALENDAR_PAGE_SIZE]));
            let id = &mut page[transport % CALENDAR_PAGE_SIZE];
            if *id == NO_CALENDAR {
                *id = u32::try_from(out.days.len())
                    .map_err(|_| RegionSnapshotError::InvalidPattern)?;
                if *id == NO_CALENDAR {
                    return Err(RegionSnapshotError::InvalidPattern);
                }
                out.days.push(TrafficDays::default());
            }
            out.days[*id as usize]
                .set(instance.day as usize, true)
                .map_err(|_| RegionSnapshotError::InvalidPattern)?;
        }
        Ok(out)
    }

    fn contains(&self, transport: TransportIdx, day: DayIdx) -> bool {
        let transport = transport.idx();
        self.pages
            .get(transport / CALENDAR_PAGE_SIZE)
            .and_then(Option::as_deref)
            .and_then(|page| self.days.get(page[transport % CALENDAR_PAGE_SIZE] as usize))
            .is_some_and(|mask| mask.test(day.idx()))
    }
}

/// One consistent view of all available chateau revisions for a static region.
///
/// Revisions are a *vector*, not a single Aspen timestamp. publication_seq
/// increments for each region-wide composition; it has no relationship to an
/// Aspen revision_ms and must not be used as an Aspen pagination cursor.
pub struct RegionRealtimeSnapshot {
    pub timetable_generation: [u8; 32],
    pub event_epoch: i64,
    pub publication_seq: u64,
    pub chateaux: Vec<ChateauRealtimeShard>,
    pub expected_chateaux: usize,
    pub missing_chateaux: Vec<String>,
    /// True when a new or faster RT edge can invalidate static-only bounds.
    /// Computed once at publication, never by every PONG query.
    pub may_shortcut: bool,
    // Built against the region's immutable topology before publication.
    lower_bound_graph: OnceLock<RealtimeLowerBoundGraph>,
    // One compact stop -> dense pattern -> run index, shared by scanning
    // and reconstruction. A run is listed once, not once per visited stop.
    location_scan_patterns: SparseAdjacency<u32>,
    scan_patterns: Vec<RegionRtPattern>,
    scan_run_offsets: Vec<usize>,
    scan_run_ids: Vec<u32>,
    suppressed_calendars: SuppressedCalendars,
    cancelled_static: Vec<StaticInstance>,
    /// Sparse O(log RT instances) lookup for saved-trip and OJP detail.
    /// Never build a dense table for every static timetable transport.
    original_instance_runs: BTreeMap<StaticInstance, RegionRtRun>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegionSnapshotError {
    UnknownChateau,
    DuplicateChateau,
    WrongGeneration,
    WrongEpoch,
    InvalidSource,
    InvalidPattern,
    SuppressionCollision,
    TooManyChateaux,
}

impl std::fmt::Display for RegionSnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for RegionSnapshotError {}

impl RegionRealtimeSnapshot {
    /// Build the lightweight regional index over immutable, already prepared
    /// per-chateau overlays. The timetable is mmap-backed and is borrowed
    /// only to verify that run/source indices belong to their actual chateau.
    /// The expected source set comes from the embedded Gentian source table.
    pub fn compose(
        tt: &ZeroCopyTimetable<'_>,
        timetable_generation: [u8; 32],
        publication_seq: u64,
        expected_chateaux: &BTreeSet<String>,
        shards: Vec<ChateauRealtimeShard>,
    ) -> Result<Self, RegionSnapshotError> {
        let event_epoch = i64::from(tt.header().first_utc_day) * 86_400;
        let mut location_patterns = BTreeMap::<u32, Vec<RegionRtPattern>>::new();
        let mut suppressed_static = BTreeSet::new();
        let mut cancelled_static = BTreeSet::new();
        let mut original_instance_runs = BTreeMap::new();
        let mut chateaux = Vec::with_capacity(shards.len());
        let mut observed = BTreeSet::new();
        let mut may_shortcut = false;

        for shard in shards {
            if !expected_chateaux.contains(&shard.chateau) {
                return Err(RegionSnapshotError::UnknownChateau);
            }
            if !observed.insert(shard.chateau.clone()) {
                return Err(RegionSnapshotError::DuplicateChateau);
            }
            if shard.overlay.timetable_generation != timetable_generation {
                return Err(RegionSnapshotError::WrongGeneration);
            }
            if shard.overlay.event_epoch != event_epoch {
                return Err(RegionSnapshotError::WrongEpoch);
            }
            // The sequence of stops is already validated by the chateau
            // overlay builder. Never allow a run to be assigned to the wrong
            // compiled GTFS source merely because stop IDs match elsewhere.
            for run in &shard.overlay.runs {
                if tt
                    .source(SourceIdx(run.source))
                    .is_none_or(|(chateau, _, _)| chateau != shard.chateau)
                {
                    return Err(RegionSnapshotError::InvalidSource);
                }
            }

            may_shortcut |= overlay_may_shortcut(tt, &shard.overlay);
            let chateau_slot =
                u32::try_from(chateaux.len()).map_err(|_| RegionSnapshotError::TooManyChateaux)?;
            for (i, run) in shard.overlay.runs.iter().enumerate() {
                if let Some(instance) = run.original {
                    let run_index =
                        u32::try_from(i).map_err(|_| RegionSnapshotError::InvalidPattern)?;
                    if original_instance_runs
                        .insert(
                            instance,
                            RegionRtRun {
                                chateau_slot,
                                run_index,
                            },
                        )
                        .is_some()
                    {
                        return Err(RegionSnapshotError::SuppressionCollision);
                    }
                }
            }
            for (&location, patterns) in &shard.overlay.location_patterns {
                if location as usize >= tt.coordinates().len() {
                    return Err(RegionSnapshotError::InvalidPattern);
                }
                let index = location_patterns.entry(location).or_default();
                for &pattern in patterns {
                    if !shard.overlay.pattern_runs.contains_key(&pattern) {
                        return Err(RegionSnapshotError::InvalidPattern);
                    }
                    index.push(RegionRtPattern {
                        chateau_slot,
                        pattern,
                    });
                }
            }
            for &instance in &shard.overlay.cancelled_static {
                if !shard
                    .overlay
                    .suppressed_static
                    .binary_search(&instance)
                    .is_ok()
                {
                    return Err(RegionSnapshotError::SuppressionCollision);
                }
                cancelled_static.insert(instance);
            }
            for &instance in &shard.overlay.suppressed_static {
                if !suppressed_static.insert(instance) {
                    // Two independent chateaux must never both suppress the
                    // same transport-day instance. Fail the entire publication.
                    return Err(RegionSnapshotError::SuppressionCollision);
                }
            }
            chateaux.push(shard);
        }
        let missing_chateaux = expected_chateaux
            .difference(&observed)
            .cloned()
            .collect::<Vec<_>>();
        let suppressed_calendars = SuppressedCalendars::build(tt, &suppressed_static)?;
        // Preserve the old BTreeSet scan order independently of hash ordering.
        let scan_patterns: Vec<_> = location_patterns
            .values()
            .flatten()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if u32::try_from(scan_patterns.len()).is_err() {
            return Err(RegionSnapshotError::InvalidPattern);
        }
        // Resolve pattern IDs and flatten the temporary location map at
        // publication. No map, per-location Vec or duplicated handle survives.
        let pattern_ids: HashMap<_, _> = scan_patterns
            .iter()
            .enumerate()
            .map(|(id, pattern)| ((pattern.chateau_slot, pattern.pattern), id as u32))
            .collect();
        let location_scan_patterns = SparseAdjacency::from_sorted_entries(
            location_patterns.into_iter().flat_map(|(location, patterns)| {
                let ids = &pattern_ids;
                patterns.into_iter().map(move |pattern| {
                    (location as usize, ids[&(pattern.chateau_slot, pattern.pattern)])
                })
            }),
        );
        let mut scan_run_offsets = Vec::with_capacity(scan_patterns.len() + 1);
        let mut scan_run_ids = Vec::new();
        for pattern in &scan_patterns {
            scan_run_offsets.push(scan_run_ids.len());
            let overlay = &chateaux[pattern.chateau_slot as usize].overlay;
            let ids = overlay
                .pattern_runs
                .get(&pattern.pattern)
                .ok_or(RegionSnapshotError::InvalidPattern)?;
            for &id in ids {
                if overlay
                    .runs
                    .get(id as usize)
                    .is_none_or(|run| run.pattern != pattern.pattern)
                {
                    return Err(RegionSnapshotError::InvalidPattern);
                }
                scan_run_ids.push(id);
            }
        }
        if !scan_patterns.is_empty() {
            scan_run_offsets.push(scan_run_ids.len());
        }
        Ok(Self {
            timetable_generation,
            event_epoch,
            publication_seq,
            chateaux,
            expected_chateaux: expected_chateaux.len(),
            missing_chateaux,
            may_shortcut,
            lower_bound_graph: OnceLock::new(),
            location_scan_patterns,
            scan_patterns,
            scan_run_offsets,
            scan_run_ids,
            suppressed_calendars,
            cancelled_static: cancelled_static.into_iter().collect(),
            original_instance_runs,
        })
    }

    /// Production prepares this before publishing. Lazy initialization also
    /// supports isolated callers constructing snapshots directly in tests.
    pub(crate) fn lower_bound_graph(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        topology: &LowerBoundTopology,
    ) -> &RealtimeLowerBoundGraph {
        self.lower_bound_graph
            .get_or_init(|| topology.realtime_graph(tt, self))
    }

    /// A successfully composed publication is safe to query even when some
    /// expected realtime chateaux are missing. Only instances present in the
    /// published source shards are suppressed; missing sources use static runs.
    pub fn is_published(&self) -> bool {
        self.publication_seq > 0
    }

    /// Full expected realtime coverage, for diagnostics and monitoring only.
    /// Some static GTFS chateaux have no realtime feed and are therefore not
    /// part of the expected *realtime* source set.
    pub fn is_complete(&self) -> bool {
        self.publication_seq > 0 && self.missing_chateaux.is_empty()
    }

    pub fn chateau_revisions(&self) -> impl Iterator<Item = (&str, u64)> {
        self.chateaux
            .iter()
            .map(|shard| (shard.chateau.as_str(), shard.overlay.revision))
    }

    /// Sparse region-level stop -> (chateau shard, pattern) lookup. Returns
    /// valid identifiers only while this exact Arc snapshot is pinned.
    pub fn patterns_at(&self, location: LocationIdx) -> impl ExactSizeIterator<Item = RegionRtPattern> + '_ {
        self.scan_pattern_ids_at(location).iter().map(move |&id| self.scan_pattern(id as usize))
    }

    pub(crate) fn scan_pattern_count(&self) -> usize {
        self.scan_patterns.len()
    }

    pub(crate) fn scan_pattern_ids_at(&self, location: LocationIdx) -> &[u32] {
        self.location_scan_patterns.row(location.idx())
    }

    pub(crate) fn scan_pattern(&self, id: usize) -> RegionRtPattern {
        self.scan_patterns[id]
    }

    /// Run IDs share one contiguous row per pattern, independent of how many
    /// stops reference it. The original shard-qualified identity is unchanged.
    pub(crate) fn scan_runs(&self, id: usize) -> impl Iterator<Item = RegionRtRun> + '_ {
        let chateau_slot = self.scan_patterns[id].chateau_slot;
        self.scan_run_ids[self.scan_run_offsets[id]..self.scan_run_offsets[id + 1]]
            .iter()
            .map(move |&run_index| RegionRtRun { chateau_slot, run_index })
    }

    pub(crate) fn route_has_suppressions(&self, route: RouteIdx) -> bool {
        self.suppressed_calendars
            .routes
            .get(route.idx())
            .copied()
            .unwrap_or(false)
    }

    pub fn runs_for(&self, pattern: RegionRtPattern) -> impl Iterator<Item = &RtRun> {
        self.chateaux
            .get(pattern.chateau_slot as usize)
            .into_iter()
            .flat_map(move |shard| shard.overlay.runs_for(pattern.pattern))
    }

    /// Stable handles into this exact regional revision, suitable for
    /// carrying through RAPTOR round labels and journey reconstruction.
    /// Do not persist these across calls to Router::pin_realtime.
    pub fn run_handles_for(
        &self,
        pattern: RegionRtPattern,
    ) -> impl Iterator<Item = RegionRtRun> + '_ {
        self.chateaux
            .get(pattern.chateau_slot as usize)
            .into_iter()
            .flat_map(move |shard| {
                shard
                    .overlay
                    .pattern_runs
                    .get(&pattern.pattern)
                    .into_iter()
                    .flat_map(|runs| runs.iter())
            })
            .map(move |&run_index| RegionRtRun {
                chateau_slot: pattern.chateau_slot,
                run_index,
            })
    }

    pub fn original_run(&self, transport: TransportIdx, day: DayIdx) -> Option<RegionRtRun> {
        self.original_instance_runs
            .get(&StaticInstance {
                transport: transport.0,
                day: day.0,
            })
            .copied()
    }

    pub fn run(&self, handle: RegionRtRun) -> Option<&RtRun> {
        self.chateaux
            .get(handle.chateau_slot as usize)?
            .overlay
            .runs
            .get(handle.run_index as usize)
    }

    pub fn run_metadata(&self, handle: RegionRtRun) -> Option<&RtRunMetadata> {
        let overlay = &self.chateaux.get(handle.chateau_slot as usize)?.overlay;
        overlay.run_metadata(handle.run_index)
    }

    pub fn run_event_kind(&self, handle: RegionRtRun, slot: usize) -> Option<RtEventKind> {
        let overlay = &self.chateaux.get(handle.chateau_slot as usize)?.overlay;
        overlay.event_kind(handle.run_index, slot)
    }

    pub(crate) fn run_event_times(&self, handle: RegionRtRun) -> Option<RtEventTimes<'_>> {
        let overlay = &self.chateaux.get(handle.chateau_slot as usize)?.overlay;
        let run = overlay.runs.get(handle.run_index as usize)?;
        overlay.event_times(run)
    }

    pub fn run_event_time(&self, handle: RegionRtRun, slot: usize) -> Option<i64> {
        self.run_event_times(handle)?.get(slot)
    }

    pub fn stops<'a, 't>(
        &'a self,
        tt: &'t ZeroCopyTimetable<'_>,
        pattern: RegionRtPattern,
    ) -> Option<&'a [PackedStop]>
    where
        't: 'a,
    {
        self.chateaux
            .get(pattern.chateau_slot as usize)?
            .overlay
            .stops(tt, pattern.pattern)
    }

    pub fn event_time(&self, pattern: RegionRtPattern, run: &RtRun, slot: usize) -> Option<i64> {
        let overlay = &self.chateaux.get(pattern.chateau_slot as usize)?.overlay;
        overlay.event_time(run, slot)
    }

    /// Important for saved/SingleTrip views: a cancelled static instance is
    /// still addressable after it has disappeared from normal RAPTOR scans.
    pub fn static_status(&self, transport: TransportIdx, day: DayIdx) -> StaticRunStatus {
        let key = StaticInstance {
            transport: transport.0,
            day: day.0,
        };
        if self.cancelled_static.binary_search(&key).is_ok() {
            StaticRunStatus::Cancelled
        } else if self.is_static_suppressed(transport, day) {
            StaticRunStatus::Replaced
        } else {
            StaticRunStatus::Scheduled
        }
    }

    pub fn is_static_suppressed(&self, transport: TransportIdx, day: DayIdx) -> bool {
        self.suppressed_calendars.contains(transport, day)
    }

    pub fn suppressed_count(&self) -> usize {
        self.suppressed_calendars.count
    }

    pub fn run_count(&self) -> usize {
        self.chateaux
            .iter()
            .map(|shard| shard.overlay.runs.len())
            .sum()
    }

    pub fn indexed_stop_count(&self) -> usize {
        self.location_scan_patterns.row_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_common::realtime_overlay::{
        RealtimeOverlayBuilder, RtPatternInput, RtPatternRef, RtRunInput,
    };
    use crate::routing_common::timetable::{
        BitfieldIdx, Clasz, Coordinate, PackedStop, Range, StringRef, TimetableOwned,
    };

    fn fixture() -> Vec<u8> {
        let mut tt = TimetableOwned::empty(20_000, 4);
        let a = tt.add_source("chateau-a", "feed-a", "attempt-a").unwrap();
        let b = tt.add_source("chateau-b", "feed-b", "attempt-b").unwrap();
        for (i, source) in [a, a, b, b].into_iter().enumerate() {
            tt.coordinates.push(Coordinate::default());
            tt.location_id.push(StringRef::default());
            tt.location_name.push(StringRef::default());
            tt.location_source.push(source);
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(0);
            tt.location_transfer_seconds.push(120);
            tt.location_routes_offsets.push(0);
            tt.footpaths_out_offsets.push(0);
            tt.footpaths_in_offsets.push(0);
            if i < 2 {
                tt.route_stops
                    .push(PackedStop::new(LocationIdx(i as u32), true, true, true, true).unwrap());
            }
        }
        tt.route_stop_offsets.push(2);
        tt.route_transport_ranges.push(Range { from: 0, to: 0 });
        tt.route_clasz.push(Clasz::Bus as u8);
        tt.route_traffic_days.push(BitfieldIdx(0));
        tt.route_section_clasz_offsets.push(0);
        tt.section_flag_offsets.push(0);
        tt.encode().unwrap()
    }

    fn shard(
        tt: &ZeroCopyTimetable<'_>,
        source: SourceIdx,
        chateau: &str,
        generation: [u8; 32],
        rev: u64,
        start: i64,
    ) -> ChateauRealtimeShard {
        let mut builder = RealtimeOverlayBuilder::new_sparse(tt, generation, rev);
        let first = if source.0 == 0 { 0 } else { 2 };
        builder
            .add_run(RtRunInput {
                source,
                original: None,
                service_date: 20_000,
                external_id: Some(format!("{chateau}-{rev}")),
                pattern: RtPatternInput::Stops(vec![
                    PackedStop::new(LocationIdx(first), true, true, true, true).unwrap(),
                    PackedStop::new(LocationIdx(first + 1), true, true, true, true).unwrap(),
                ]),
                metadata: None,
                event_times: vec![start, start + 100],
            })
            .unwrap();
        ChateauRealtimeShard {
            chateau: chateau.into(),
            overlay: Arc::new(builder.finish().unwrap()),
        }
    }

    #[test]
    fn snapshot_shares_chateau_arrays_and_keeps_pattern_namespaces_distinct() {
        let bytes = fixture();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let epoch = i64::from(tt.header().first_utc_day) * 86_400;
        let generation = [7; 32];
        let original = shard(&tt, SourceIdx(0), "chateau-a", generation, 1, epoch + 1);
        let other = shard(&tt, SourceIdx(1), "chateau-b", generation, 1, epoch + 2);
        let keep = Arc::clone(&original.overlay);
        let expected = BTreeSet::from(["chateau-a".to_owned(), "chateau-b".to_owned()]);
        let region =
            RegionRealtimeSnapshot::compose(&tt, generation, 1, &expected, vec![original, other])
                .unwrap();
        assert!(region.is_complete());
        assert_eq!(region.expected_chateaux, 2);
        assert_eq!(region.run_count(), 2);
        assert!(Arc::ptr_eq(&region.chateaux[0].overlay, &keep));
        let pat = region.patterns_at(LocationIdx(0)).next().unwrap();
        assert_eq!(pat.chateau_slot, 0);
        assert_eq!(region.runs_for(pat).count(), 1);
        assert_eq!(
            region.event_time(pat, region.runs_for(pat).next().unwrap(), 0),
            Some(epoch + 1)
        );
        let run = region.run_handles_for(pat).next().unwrap();
        assert_eq!(run.chateau_slot, 0);
        assert_eq!(region.run(run).unwrap().service_date, 20_000);
        assert_eq!(region.run_event_time(run, 0), Some(epoch + 1));
        let events = region.run_event_times(run).unwrap();
        assert_eq!(events.get(0), Some(epoch + 1));
        assert_eq!(events.get(1), Some(epoch + 101));
        assert_eq!(events.get(2), None);
        let id = region.scan_pattern_ids_at(LocationIdx(0))[0] as usize;
        assert_eq!(region.scan_pattern_ids_at(LocationIdx(1)), &[id as u32]);
        assert_eq!(region.scan_runs(id).collect::<Vec<_>>(), vec![run]);
        assert_eq!(region.indexed_stop_count(), 4);
        assert_eq!(region.patterns_at(LocationIdx(999)).len(), 0);
        assert_eq!(
            region.stops(&tt, pat).unwrap()[0].location(),
            LocationIdx(0)
        );
        let other_pat = region.patterns_at(LocationIdx(2)).next().unwrap();
        assert_eq!(other_pat.chateau_slot, 1);
        assert_eq!(pat.pattern, RtPatternRef::Dynamic(0));
        assert_eq!(other_pat.pattern, RtPatternRef::Dynamic(0));
        assert_eq!(region.runs_for(other_pat).count(), 1);
    }

    #[test]
    fn compact_index_shares_runs_across_stops_and_deduplicates_circular_patterns() {
        let bytes = fixture();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let epoch = i64::from(tt.header().first_utc_day) * 86_400;
        let generation = [7; 32];
        let mut builder = RealtimeOverlayBuilder::new_sparse(&tt, generation, 1);
        for i in 0..2 {
            let start = epoch + i * 300;
            builder.add_run(RtRunInput {
                source: SourceIdx(0),
                original: None,
                service_date: 20_000,
                external_id: Some(format!("circle-{i}")),
                pattern: RtPatternInput::Stops(vec![
                    PackedStop::new(LocationIdx(0), true, true, true, true).unwrap(),
                    PackedStop::new(LocationIdx(1), true, true, true, true).unwrap(),
                    PackedStop::new(LocationIdx(0), true, true, true, true).unwrap(),
                ]),
                event_times: vec![start, start + 100, start + 110, start + 200],
                metadata: None,
            }).unwrap();
        }
        let region = RegionRealtimeSnapshot::compose(
            &tt, generation, 1, &BTreeSet::from(["chateau-a".to_owned()]),
            vec![ChateauRealtimeShard {
                chateau: "chateau-a".into(),
                overlay: Arc::new(builder.finish().unwrap()),
            }],
        ).unwrap();
        assert_eq!(region.scan_pattern_count(), 1);
        assert_eq!(region.indexed_stop_count(), 2);
        assert_eq!(region.scan_pattern_ids_at(LocationIdx(0)), &[0]);
        assert_eq!(region.scan_pattern_ids_at(LocationIdx(1)), &[0]);
        assert!(region.scan_pattern_ids_at(LocationIdx(2)).is_empty());
        assert_eq!(region.scan_run_ids.len(), 2);
        let handles = region.scan_runs(0).collect::<Vec<_>>();
        let pattern = region.patterns_at(LocationIdx(0)).next().unwrap();
        assert_eq!(handles, region.run_handles_for(pattern).collect::<Vec<_>>());
        assert_eq!(region.stops(&tt, pattern).unwrap().len(), 3);
        assert_eq!(region.run_event_times(handles[1]).unwrap().get(0), Some(epoch + 300));
    }

    #[test]
    fn missing_chateau_and_generation_mismatch_are_explicit() {
        let bytes = fixture();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let epoch = i64::from(tt.header().first_utc_day) * 86_400;
        let expected = BTreeSet::from(["chateau-a".to_owned(), "chateau-b".to_owned()]);
        let one = shard(&tt, SourceIdx(0), "chateau-a", [1; 32], 1, epoch + 1);
        let partial =
            RegionRealtimeSnapshot::compose(&tt, [1; 32], 1, &expected, vec![one.clone()]).unwrap();
        assert!(!partial.is_complete());
        assert!(partial.is_published());
        assert_eq!(partial.missing_chateaux, ["chateau-b"]);
        assert_eq!(partial.run_count(), 1);
        let wrong = RegionRealtimeSnapshot::compose(&tt, [2; 32], 2, &expected, vec![one]);
        assert!(matches!(wrong, Err(RegionSnapshotError::WrongGeneration)));
    }

    #[test]
    fn reject_cross_chateau_source_assignment() {
        let bytes = fixture();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let epoch = i64::from(tt.header().first_utc_day) * 86_400;
        let expected = BTreeSet::from(["chateau-a".to_owned(), "chateau-b".to_owned()]);
        let wrong = shard(&tt, SourceIdx(0), "chateau-b", [1; 32], 1, epoch + 1);
        let result = RegionRealtimeSnapshot::compose(&tt, [1; 32], 1, &expected, vec![wrong]);
        assert!(matches!(result, Err(RegionSnapshotError::InvalidSource)));
    }
}
