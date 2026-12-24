//! Bidirectional RT route-scan kernel, following Nigiri's per-run RT scan.
//! Works on a pinned, complete region snapshot; static arrays stay mmap.
//! Every candidate carries a shard-qualified handle for reconstruction.

use crate::routing_common::nigiri_raptor::Marks;
use crate::routing_common::realtime_region::{
    RegionRealtimeSnapshot, RegionRtPattern, RegionRtRun,
};
use crate::routing_common::timetable::{LocationIdx, ZeroCopyTimetable};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RtScanCandidate {
    pub run: RegionRtRun,
    pub pattern: RegionRtPattern,
    pub from_stop: u32,
    pub to_stop: u32,
    pub board_index: u32,
    pub alight_index: u32,
    pub departure_unix_seconds: i64,
    pub arrival_unix_seconds: i64,
}

/// Previous round entries are absolute earliest ready-to-board Unix seconds
/// for forward scans or latest ready-to-alight Unix seconds for reverse.
/// Unreachable entries must be i64::MAX (forward) or i64::MIN (reverse).
/// Transfer minima, dominance and journey reconstruction belong to caller.
/// All indexed stop visits are deduplicated by shard-qualified pattern.
pub fn scan_realtime_round(
    tt: &ZeroCopyTimetable<'_>,
    snapshot: &RegionRealtimeSnapshot,
    previous: &[i64],
    marked: &[usize],
    reverse: bool,
    emit: impl FnMut(RtScanCandidate),
) {
    scan_realtime_round_with(
        tt,
        snapshot,
        marked,
        reverse,
        |stop| previous.get(stop).copied(),
        emit,
    );
}

/// Zero-copy version for NigiriRaptor: pass the compressed previous-round
/// i32 label slice through a closure instead of allocating an extra i64
/// label array on every round.
pub fn scan_realtime_round_with(
    tt: &ZeroCopyTimetable<'_>,
    snapshot: &RegionRealtimeSnapshot,
    marked: &[usize],
    reverse: bool,
    ready_at: impl Fn(usize) -> Option<i64>,
    emit: impl FnMut(RtScanCandidate),
) {
    scan_realtime_round_filtered(tt, snapshot, marked, reverse, u16::MAX, ready_at, emit);
}

/// Mode-restricted realtime scan, using the same transport mask as static RAPTOR.
pub fn scan_realtime_round_filtered(
    tt: &ZeroCopyTimetable<'_>,
    snapshot: &RegionRealtimeSnapshot,
    marked: &[usize],
    reverse: bool,
    allowed_modes: u16,
    ready_at: impl Fn(usize) -> Option<i64>,
    emit: impl FnMut(RtScanCandidate),
) {
    scan_realtime_round_bounded(
        tt,
        snapshot,
        marked,
        reverse,
        allowed_modes,
        ready_at,
        |_, _| true,
        emit,
    );
}

/// Check actual boarding events before carrying runs. PING-derived bounds
/// are applied to ride endpoints by the caller, not to departure times.
pub(crate) fn scan_realtime_round_bounded(
    tt: &ZeroCopyTimetable<'_>,
    snapshot: &RegionRealtimeSnapshot,
    marked: &[usize],
    reverse: bool,
    allowed_modes: u16,
    ready_at: impl Fn(usize) -> Option<i64>,
    can_board: impl Fn(usize, i64) -> bool,
    emit: impl FnMut(RtScanCandidate),
) {
    if marked.is_empty() || !snapshot.is_published() || snapshot.scan_pattern_count() == 0 {
        return;
    }
    // Compatibility adapter for callers that provide a slice. Production RAPTOR
    // calls the bitmap kernel directly with its persistent workspace.
    let mut station_marks = Marks::new(tt.coordinates().len());
    for &stop in marked {
        if stop < tt.coordinates().len() {
            station_marks.set(stop);
        }
    }
    let mut pattern_marks = Marks::new(snapshot.scan_pattern_count());
    scan_realtime_round_marked(
        tt,
        snapshot,
        &station_marks,
        &mut pattern_marks,
        reverse,
        allowed_modes,
        ready_at,
        can_board,
        emit,
    );
}

pub(crate) fn scan_realtime_round_marked(
    tt: &ZeroCopyTimetable<'_>,
    snapshot: &RegionRealtimeSnapshot,
    marked: &Marks,
    pattern_marks: &mut Marks,
    reverse: bool,
    allowed_modes: u16,
    ready_at: impl Fn(usize) -> Option<i64>,
    can_board: impl Fn(usize, i64) -> bool,
    mut emit: impl FnMut(RtScanCandidate),
) {
    if !snapshot.is_published() || snapshot.scan_pattern_count() == 0 {
        return;
    }
    pattern_marks.clear();
    for stop in marked.iter() {
        // RAPTOR's station bitmap also contains the intermodal destination.
        if stop >= tt.coordinates().len() {
            continue;
        }
        let ids = snapshot.scan_pattern_ids_at(LocationIdx(stop as u32));
        if ids.is_empty() {
            continue;
        }
        let Some(ready) = ready_at(stop) else {
            continue;
        };
        if ready == if reverse { i64::MIN } else { i64::MAX } {
            continue;
        }
        for &id in ids {
            pattern_marks.set(id as usize);
        }
    }

    for id in pattern_marks.iter() {
        let pattern = snapshot.scan_pattern(id);
        let Some(stops) = snapshot.stops(tt, pattern) else {
            continue;
        };
        if stops.len() < 2 {
            continue;
        }
        for handle in snapshot.scan_runs(id) {
            if !crate::routing_common::mode_filter::allows_realtime_run(
                tt,
                snapshot,
                handle,
                allowed_modes,
            ) {
                continue;
            }
            let Some(events) = snapshot.run_event_times(handle) else {
                continue;
            };
            let mut carried: Option<(usize, u32, i64)> = None;
            if reverse {
                for pos in (0..stops.len()).rev() {
                    let stop = stops[pos];
                    let loc = stop.location().idx();
                    // Reverse scan: start by alighting at an accessible stop,
                    // then emit earlier boardings on the same RT run.
                    if pos + 1 < stops.len() && stop.outbound() {
                        if let Some((alight, to_stop, arrival)) = carried {
                            if let Some(departure) = events.get(pos * 2) {
                                if departure <= arrival {
                                    emit(RtScanCandidate {
                                        run: handle,
                                        pattern,
                                        from_stop: loc as u32,
                                        to_stop,
                                        board_index: pos as u32,
                                        alight_index: alight as u32,
                                        departure_unix_seconds: departure,
                                        arrival_unix_seconds: arrival,
                                    });
                                }
                            }
                        }
                    }
                    if pos > 0
                        && stop.inbound()
                        && marked.test(loc)
                        && let Some(ready) = ready_at(loc)
                        && ready != i64::MIN
                        && let Some(arrival) = events.get(pos * 2 - 1)
                        && arrival <= ready
                        && can_board(loc, arrival)
                        && carried.is_none_or(|(_, _, current)| arrival > current)
                    {
                        carried = Some((pos, loc as u32, arrival));
                    }
                }
            } else {
                for (pos, stop) in stops.iter().copied().enumerate() {
                    let loc = stop.location().idx();
                    if pos > 0 && stop.inbound() {
                        if let Some((board, from_stop, departure)) = carried {
                            if let Some(arrival) = events.get(pos * 2 - 1) {
                                if arrival >= departure {
                                    emit(RtScanCandidate {
                                        run: handle,
                                        pattern,
                                        from_stop,
                                        to_stop: loc as u32,
                                        board_index: board as u32,
                                        alight_index: pos as u32,
                                        departure_unix_seconds: departure,
                                        arrival_unix_seconds: arrival,
                                    });
                                }
                            }
                        }
                    }
                    if pos + 1 < stops.len()
                        && stop.outbound()
                        && carried.is_none()
                        && marked.test(loc)
                        && let Some(ready) = ready_at(loc)
                        && ready != i64::MAX
                        && let Some(departure) = events.get(pos * 2)
                        && departure >= ready
                        && can_board(loc, departure)
                    {
                        carried = Some((pos, loc as u32, departure));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_common::realtime_overlay::{
        RealtimeOverlayBuilder, RtPatternInput, RtRunInput,
    };
    use crate::routing_common::realtime_region::ChateauRealtimeShard;
    use crate::routing_common::timetable::{
        Coordinate, PackedStop, SourceIdx, StringRef, TimetableOwned,
    };
    use std::collections::BTreeSet;
    use std::sync::Arc;

    #[test]
    fn forward_and_reverse_scan_use_exact_events_and_skip_closed_stops() {
        let mut owned = TimetableOwned::empty(20_000, 10);
        let source = owned.add_source("c", "f", "a").unwrap();
        for _ in 0..4 {
            owned.coordinates.push(Coordinate::default());
            owned.location_id.push(StringRef::default());
            owned.location_name.push(StringRef::default());
            owned.location_source.push(source);
            owned.location_parent.push(LocationIdx::INVALID);
            owned.location_type.push(0);
            owned.location_transfer_seconds.push(0);
            owned.location_routes_offsets.push(0);
            owned.footpaths_out_offsets.push(0);
            owned.footpaths_in_offsets.push(0);
        }
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let epoch = 20_000_i64 * 86_400;
        let mut builder = RealtimeOverlayBuilder::new_sparse(&tt, [3; 32], 11);
        builder
            .add_run(RtRunInput {
                source,
                original: None,
                service_date: 20_000,
                external_id: Some("added-trip".into()),
                pattern: RtPatternInput::Stops(vec![
                    PackedStop::new(LocationIdx(0), true, true, true, true).unwrap(),
                    PackedStop::new(LocationIdx(1), false, false, false, false).unwrap(),
                    PackedStop::new(LocationIdx(2), true, true, true, true).unwrap(),
                    PackedStop::new(LocationIdx(3), true, true, true, true).unwrap(),
                ]),
                event_times: vec![
                    epoch + 100,
                    epoch + 150,
                    epoch + 160,
                    epoch + 200,
                    epoch + 210,
                    epoch + 260,
                ],
                metadata: None,
            })
            .unwrap();
        let mut expected = BTreeSet::new();
        expected.insert("c".to_owned());
        // Missing realtime feeds elsewhere in the region must not disable
        // this source's forward/reverse scans.
        expected.insert("other-chateau-without-snapshot".to_owned());
        let rt = RegionRealtimeSnapshot::compose(
            &tt,
            [3; 32],
            1,
            &expected,
            vec![ChateauRealtimeShard {
                chateau: "c".to_owned(),
                overlay: Arc::new(builder.finish().unwrap()),
            }],
        )
        .unwrap();

        assert!(rt.is_published());
        assert!(!rt.is_complete());
        let mut prev = vec![i64::MAX; 4];
        prev[0] = epoch + 90;
        let mut candidates = Vec::new();
        scan_realtime_round(&tt, &rt, &prev, &[0], false, |c| candidates.push(c));
        assert_eq!(
            candidates.iter().map(|c| c.to_stop).collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(candidates[0].departure_unix_seconds, epoch + 100);
        assert_eq!(candidates[0].arrival_unix_seconds, epoch + 200);

        // The production bitmap kernel must scan a shared pattern once even
        // when multiple marked stops point to it, and reset between rounds.
        let mut station_marks = Marks::new(4);
        let mut pattern_marks = Marks::new(rt.scan_pattern_count());
        station_marks.set(0);
        station_marks.set(2);
        prev[2] = epoch + 205;
        let mut bitmap_candidates = Vec::new();
        scan_realtime_round_marked(
            &tt,
            &rt,
            &station_marks,
            &mut pattern_marks,
            false,
            u16::MAX,
            |loc| prev.get(loc).copied(),
            |_, _| true,
            |c| bitmap_candidates.push(c),
        );
        assert_eq!(bitmap_candidates, candidates);
        station_marks.clear();
        bitmap_candidates.clear();
        scan_realtime_round_marked(
            &tt,
            &rt,
            &station_marks,
            &mut pattern_marks,
            false,
            u16::MAX,
            |loc| prev.get(loc).copied(),
            |_, _| true,
            |c| bitmap_candidates.push(c),
        );
        assert!(bitmap_candidates.is_empty());

        let mut prev = vec![i64::MIN; 4];
        prev[3] = epoch + 270;
        candidates.clear();
        scan_realtime_round(&tt, &rt, &prev, &[3], true, |c| candidates.push(c));
        assert_eq!(
            candidates.iter().map(|c| c.from_stop).collect::<Vec<_>>(),
            vec![2, 0]
        );
        assert_eq!(candidates[1].departure_unix_seconds, epoch + 100);
        assert_eq!(candidates[1].arrival_unix_seconds, epoch + 260);
        assert!(
            !candidates
                .iter()
                .any(|c| c.from_stop == 1 || c.to_stop == 1)
        );
    }
}
