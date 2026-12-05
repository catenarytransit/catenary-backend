//! Compressed event columns and event-day lookup adapted from Nigiri.
//! See third_party/nigiri-LICENSE and docs/nigiri-profile-parity.md.
//!
//! The v5 mmap stays in seconds. This immutable view is constructed once at
//! timetable load, not once per query/day. Original transport IDs are retained.
use crate::routing_common::raptor_query::RaptorStats;
use crate::routing_common::routing_index::IndexArray;
use crate::routing_common::timetable::{BitfieldIdx, RouteIdx, TransportIdx, TrafficDays, ZeroCopyTimetable};
use std::collections::HashMap;

const DAY: i64 = 86_400;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SelectedTransport {
    pub transport: TransportIdx,
    /// UTC day of the first departure, relative to first_utc_day.
    pub start_day: usize,
    pub event: i64,
}

/// Nigiri's event_times: first departure + event-major pattern offset.
/// No expanded stop-times matrix or query-local calendar index is needed.
#[derive(Clone)]
pub(crate) struct TransportChain {
    pub(crate) transports: IndexArray<TransportIdx>,
    pub(crate) first_departures: IndexArray<u32>,
    pub(crate) patterns: IndexArray<usize>,
    pub(crate) offsets: IndexArray<u32>,
    pub(crate) n_patterns: usize,
    pub(crate) calendars: IndexArray<BitfieldIdx>,
    /// Union of service calendars shifted to all days on which a vehicle runs.
    /// This can extend past the last start day for overnight vehicles.
    pub(crate) event_days: IndexArray<u64>,
}

/// Inclusive UTC event-day range intersection. Bits are relative to the
/// timetable epoch, NOT to a trip's service day. The chain compiler shifts
/// original/retained service masks to cover overnight events.
pub(crate) fn event_days_intersect(words:&[u64],lo:i64,hi:i64)->bool{
    if words.is_empty() || hi<0 || lo>hi{return false;}
    let lo=lo.max(0) as usize;
    let hi=(hi as u64).min((words.len()*64-1) as u64) as usize;
    if lo>hi{return false;}
    let (a,b)=(lo/64,hi/64);
    let first=u64::MAX<<(lo%64);
    let last=u64::MAX>>(63-hi%64);
    if a==b{return words[a]&first&last!=0;}
    words[a]&first!=0 || words[b]&last!=0 || words[a+1..b].iter().any(|&w|w!=0)
}

#[derive(Clone,Copy,PartialEq,Eq)]
pub(crate) enum LookupEligibility{
    Allowed,
    RetainedCalendar,
    Partition,
    Realtime,
    Other,
}
impl TransportChain {
    pub(crate) fn has_event_days(&self,lo:i64,hi:i64)->bool{
        event_days_intersect(&self.event_days,lo,hi)
    }
    // Compact the selected transport columns once, not on every lookup.
    pub(crate) fn retained_columns(&self, positions:&[u32], keep: impl Fn(TransportIdx)->bool) -> Option<Self> {
        let columns:Vec<_>=(0..self.transports.len()).filter(|&i|keep(self.transports[i])).collect();
        if columns.is_empty() { return None; }
        let mut used=Vec::new();
        let mut remap=vec![usize::MAX;self.n_patterns];
        for &i in &columns {
            let p=self.patterns[i];
            if remap[p]==usize::MAX { remap[p]=used.len(); used.push(p); }
        }
        // Dense event-major columns, no unused original stop slots.
        let mut offsets=Vec::with_capacity((positions.len()*2-2)*used.len());
        let mut copy_slot=|slot:usize| {
            offsets.extend(used.iter().map(|&p|self.offsets[slot*self.n_patterns+p]));
        };
        for (i,&pos) in positions.iter().enumerate() {
            if i>0 {copy_slot(pos as usize*2-1);}
            if i+1<positions.len() {copy_slot(pos as usize*2);}
        }
        Some(Self {
            transports:IndexArray::owned(columns.iter().map(|&i|self.transports[i]).collect()),
            first_departures:IndexArray::owned(columns.iter().map(|&i|self.first_departures[i]).collect()),
            patterns:IndexArray::owned(columns.iter().map(|&i|remap[self.patterns[i]]).collect()),
            calendars:IndexArray::owned(columns.iter().map(|&i|self.calendars[i]).collect()),
            offsets:IndexArray::owned(offsets),
            n_patterns:used.len(),
            // Superset of active days; individual calendars remain authoritative.
            event_days:IndexArray::owned(self.event_days.to_vec()),
        })
    }

    pub(crate) fn event_offset(&self, column: usize, slot: usize) -> i64 {
        i64::from(self.first_departures[column])
            + i64::from(self.offsets[slot * self.n_patterns + self.patterns[column]])
    }

    /// Same guard and day conversion as raptor::get_earliest_transport:
    /// binary search only on the first event day; then visit chronological
    /// event days, pruning on the candidate event + destination lower bound.
    pub(crate) fn select(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        slot: usize,
        ready: i64,
        reverse: bool,
        destination_bound: i64,
        lower_bound: u32,
        stats: &mut RaptorStats,
    ) -> Option<SelectedTransport> {
        self.select_filtered(
            tt,
            slot,
            ready,
            reverse,
            destination_bound,
            lower_bound,
            stats,
            |_, _| true,
        )
    }

    /// Keep the exact FIFO chain search and calendar tests, but skip a
    /// specific static transport/service-day instance when realtime replaced
    /// or cancelled it. Continue searching the chain for the next eligible
    /// service instead of discarding the entire route.
    pub(crate) fn select_filtered(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        slot: usize,
        ready: i64,
        reverse: bool,
        destination_bound: i64,
        lower_bound: u32,
        stats: &mut RaptorStats,
        allow: impl Fn(TransportIdx, usize) -> bool,
    ) -> Option<SelectedTransport> {
        self.select_filtered_column(tt,slot,ready,reverse,destination_bound,lower_bound,stats,allow)
            .map(|(selected,_)|selected)
    }

    // A consolidated chain is sorted by event time, not by TransportIdx.
    // Return the selected event-major column without an ID search.
    pub(crate) fn select_filtered_column(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        slot: usize,
        ready: i64,
        reverse: bool,
        destination_bound: i64,
        lower_bound: u32,
        stats: &mut RaptorStats,
        allow: impl Fn(TransportIdx, usize) -> bool,
    ) -> Option<(SelectedTransport,usize)> {
        self.select_filtered_column_with_index(tt,slot,ready,reverse,destination_bound,
            lower_bound,stats,|transport,day,_|allow(transport,day))
    }

    // Day-specific reduced patterns may have the same TransportIdx in
    // different columns. Test the retained calendar of the selected column,
    // rather than assuming transport ID uniquely identifies its pattern.
    pub(crate) fn select_filtered_column_with_index(
        &self,tt:&ZeroCopyTimetable<'_>,slot:usize,ready:i64,reverse:bool,
        destination_bound:i64,lower_bound:u32,stats:&mut RaptorStats,
        allow:impl Fn(TransportIdx,usize,usize)->bool,
    )->Option<(SelectedTransport,usize)>{
        self.select_filtered_column_diagnosed(tt,slot,ready,reverse,destination_bound,
            lower_bound,stats,false,|t,d,c|if allow(t,d,c){LookupEligibility::Allowed}else{LookupEligibility::Other})
    }

    pub(crate) fn select_filtered_column_diagnosed(
        &self,tt:&ZeroCopyTimetable<'_>,slot:usize,ready:i64,reverse:bool,
        destination_bound:i64,lower_bound:u32,stats:&mut RaptorStats,compressed:bool,
        allow:impl Fn(TransportIdx,usize,usize)->LookupEligibility,
    )->Option<(SelectedTransport,usize)>{
        self.select_filtered_column_with_calendar(tt,slot,ready,reverse,destination_bound,
            lower_bound,stats,compressed,None,allow)
    }

    // FIFO chains have equal event-day offsets for every column at a slot.
    // Select the service-start-day bitset before testing candidate timings.
    pub(crate) fn select_filtered_column_with_calendar(
        &self,tt:&ZeroCopyTimetable<'_>,slot:usize,ready:i64,reverse:bool,
        destination_bound:i64,lower_bound:u32,stats:&mut RaptorStats,compressed:bool,
        eligible:Option<&[u64]>,
        allow:impl Fn(TransportIdx,usize,usize)->LookupEligibility,
    )->Option<(SelectedTransport,usize)>{
        stats.transport_lookup_calls += 1;
        let base = i64::from(tt.header().first_utc_day) * DAY;
        let first_day = (ready - base).div_euclid(DAY);
        let second = (ready - base).rem_euclid(DAY);
        let limit = if reverse {
            destination_bound.saturating_add(i64::from(lower_bound))
        } else {
            destination_bound.saturating_sub(i64::from(lower_bound))
        };
        if if reverse {
            ready < limit
        } else {
            ready > limit
        } {
            stats.transport_bound_prunes += 1;
            if let Some(d)=stats.diagnostic_lookup(compressed){d.bound_prunes+=1;}
            return None;
        }
        let last_day = (limit - base).div_euclid(DAY);
        let mut day = first_day;
        while if reverse {
            day >= last_day
        } else {
            day <= last_day
        } {
            stats.transport_days_tested += 1;
            let active = day >= 0
                && self
                    .event_days
                    .get(day as usize / 64)
                    .is_some_and(|word| word & (1u64 << (day as usize % 64)) != 0);
            if active {
                stats.active_transport_days += 1;
                let n = self.transports.len();
                let column = |pos: usize| if reverse { n - pos - 1 } else { pos };
                // Every FIFO column at this slot has the same UTC-day offset.
                // Reject empty retained service-day rows before any timing probes.
                let eligible_row=if let Some(words)=eligible{
                    let width=n.div_ceil(64);
                    let service_day=day-self.event_offset(0,slot)/DAY;
                    let row=usize::try_from(service_day).ok()
                        .and_then(|d|d.checked_mul(width))
                        .and_then(|start|words.get(start..start+width));
                    match row{
                        Some(row) if row.iter().any(|&w|w!=0)=>Some(row),
                        _=>{day+=if reverse{-1}else{1};continue;}
                    }
                }else{None};
                let mut first = 0;
                if day == first_day {
                    let mut hi = n;
                    while first < hi {
                        let mid = first + (hi - first) / 2;
                        stats.transport_lookup_probes += 1;
                        if let Some(d)=stats.diagnostic_lookup(compressed){d.binary_search_probes+=1;}
                        let value = self.event_offset(column(mid), slot) % DAY;
                        if if reverse {
                            value > second
                        } else {
                            value < second
                        } {
                            first = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                }
                let mut pos=first;
                while pos<n {
                    if let Some(row)=eligible_row{
                        let Some(next)=next_eligible_position(row,n,pos,reverse) else{break;};
                        pos=next;
                    }
                    let col=column(pos);
                    pos+=1;
                    stats.transport_lookup_probes += 1;
                    if let Some(d)=stats.diagnostic_lookup(compressed){d.candidate_probes+=1;}
                    let offset = self.event_offset(col, slot);
                    let event = base + day * DAY + offset % DAY;
                    if if reverse {
                        event < limit
                    } else {
                        event > limit
                    } {
                        stats.transport_bound_prunes += 1;
                        if let Some(d)=stats.diagnostic_lookup(compressed){d.bound_prunes+=1;}
                        return None;
                    }
                    let start_day = day - offset / DAY;
                    if start_day < 0 || start_day >= i64::from(tt.header().day_count) {
                        if let Some(d)=stats.diagnostic_lookup(compressed){d.invalid_service_day+=1;}
                        continue;
                    }
                    if !tt.bitfields()[self.calendars[col].idx()].test(start_day as usize){
                        if let Some(d)=stats.diagnostic_lookup(compressed){d.original_calendar_rejected+=1;}
                        continue;
                    }
                    let eligibility=allow(self.transports[col],start_day as usize,col);
                    if eligibility!=LookupEligibility::Allowed{
                        if let Some(d)=stats.diagnostic_lookup(compressed){
                            match eligibility{
                                LookupEligibility::RetainedCalendar=>d.retained_calendar_rejected+=1,
                                LookupEligibility::Partition=>d.partition_rejected+=1,
                                LookupEligibility::Realtime=>d.realtime_rejected+=1,
                                LookupEligibility::Other=>d.other_filter_rejected+=1,
                                LookupEligibility::Allowed=>unreachable!(),
                            }
                        }
                        continue;
                    }
                    if let Some(d)=stats.diagnostic_lookup(compressed){d.successes+=1;}
                    return Some((SelectedTransport {
                        transport: self.transports[col],
                        start_day: start_day as usize,
                        event,
                    },col));
                }
            }else if let Some(d)=stats.diagnostic_lookup(compressed){d.inactive_event_days+=1;}
            day += if reverse { -1 } else { 1 };
        }
        if let Some(d)=stats.diagnostic_lookup(compressed){d.exhausted+=1;}
        None
    }
}

// Find the next eligible original column in scan order.
fn next_eligible_position(words:&[u64],n:usize,pos:usize,reverse:bool)->Option<usize>{
    if pos>=n{return None;}
    let col=if reverse{n-1-pos}else{pos};
    let mut wi=col/64;
    if reverse{
        let mut word=words[wi]&(u64::MAX>>(63-col%64));
        loop{
            if word!=0{
                let c=wi*64+63-word.leading_zeros() as usize;
                return Some(n-1-c);
            }
            if wi==0{return None;}
            wi-=1;word=words[wi];
        }
    }else{
        let mut word=words[wi]&(u64::MAX<<(col%64));
        loop{
            if word!=0{
                let c=wi*64+word.trailing_zeros() as usize;
                return (c<n).then_some(c);
            }
            wi+=1;word=*words.get(wi)?;
        }
    }
}

#[test]
fn eligible_columns_skip_gaps_in_both_directions(){
    let words=[1u64<<63, (1u64<<0)|(1u64<<5)];
    assert_eq!(next_eligible_position(&words,70,0,false),Some(63));
    assert_eq!(next_eligible_position(&words,70,64,false),Some(64));
    assert_eq!(next_eligible_position(&words,70,65,false),Some(69));
    assert_eq!(next_eligible_position(&words,70,70,false),None);
    assert_eq!(next_eligible_position(&words,70,0,true),Some(0));
    assert_eq!(next_eligible_position(&words,70,1,true),Some(5));
    assert_eq!(next_eligible_position(&words,70,6,true),Some(6));
    assert_eq!(next_eligible_position(&words,70,7,true),None);
}

/// Rebuild FIFO chains from absolute offsets of retained trip events, across
/// original route and timing-profile IDs. All rows have the same packed stop
/// sequence. Equal day-offset vectors are essential: modulo-day sorting alone
/// is insufficient for a trip crossing midnight or running for several days.
/// Sort lexicographically by all retained events (stable ID tie-break), then
/// greedily place each row in a compatible non-overtaking chain.
#[cfg(test)]
pub(crate) fn consolidate_retained_trips(
    tt:&ZeroCopyTimetable<'_>,rows:Vec<(TransportIdx,Vec<u32>)>,
)->Vec<TransportChain>{
    let rows=rows.into_iter().map(|(t,events)|(t,events,tt.transport_traffic_days()[t.idx()].0)).collect();
    consolidate_retained_trips_with_days(tt,rows,tt.bitfields())
        .into_iter().map(|(chain,_)|chain).collect()
}

pub(crate) fn consolidate_retained_trips_with_days(
    tt:&ZeroCopyTimetable<'_>,
    mut rows:Vec<(TransportIdx,Vec<u32>,u32)>,
    day_masks:&[TrafficDays],
)->Vec<(TransportChain,Vec<u32>)>{
    if rows.is_empty(){return Vec::new();}
    let slots=rows[0].1.len();
    assert!(slots>0,"empty retained event pattern");
    for (transport,events,mask) in &rows{
        assert_eq!(events.len(),slots,"retained event width for transport {}",transport.0);
        assert!((*mask as usize)<day_masks.len(),
            "invalid retained mask {mask} for transport {}",transport.0);
        if let Some((slot,pair))=events.windows(2).enumerate().find(|(_,w)|w[0]>w[1]){
            panic!("nonchronological retained transport {} mask {mask} events {slot}/{}: {} > {}",
                transport.0,slot+1,pair[0],pair[1]);
        }
    }
    rows.sort_unstable_by(|a,b|a.1.cmp(&b.1).then_with(||a.0.0.cmp(&b.0.0)).then_with(||a.2.cmp(&b.2)));
    let mut groups=Vec::<Vec<(TransportIdx,Vec<u32>,u32)>>::new();
    let mut by_days=HashMap::<Vec<u32>,Vec<usize>>::new();
    for (transport,events,mask) in rows{
        let days=events.iter().map(|&event|event/(DAY as u32)).collect::<Vec<_>>();
        let candidates=by_days.entry(days).or_default();
        if let Some(i)=candidates.iter().copied().find(|&i|{
            groups[i].last().unwrap().1.iter().zip(&events).all(|(a,b)|a<=b)
        }){
            groups[i].push((transport,events,mask));
        }else{
            candidates.push(groups.len());
            groups.push(vec![(transport,events,mask)]);
        }
    }
    groups.into_iter().map(|group|{
        let mut transports=Vec::with_capacity(group.len());
        let mut first_departures=Vec::with_capacity(group.len());
        let mut calendars=Vec::with_capacity(group.len());
        let mut mask_ids=Vec::with_capacity(group.len());
        let mut patterns=Vec::with_capacity(group.len());
        let mut ids=HashMap::<Vec<u32>,usize>::new();
        let mut profiles=Vec::<Vec<u32>>::new();
        let max_day=group[0].1[slots-1] as usize/(DAY as usize);
        let mut event_days=vec![0u64;(tt.header().day_count as usize+max_day).div_ceil(64)];
        for (transport,events,mask) in group{
            let first=events[0];
            let relative=events.iter().map(|&event|event-first).collect::<Vec<_>>();
            let pattern=*ids.entry(relative.clone()).or_insert_with(||{
                let id=profiles.len();profiles.push(relative);id
            });
            let calendar=tt.transport_traffic_days()[transport.idx()];
            transports.push(transport);
            first_departures.push(first);
            calendars.push(calendar);
            mask_ids.push(mask);
            patterns.push(pattern);
            // Skip event days that contain no retained transport instances.
            // The actual trip start calendar remains an additional check.
            for shift in 0..=max_day{
                for (wi,&word) in day_masks[mask as usize].words.iter().enumerate(){
                    let out=wi+shift/64;
                    let bits=shift%64;
                    if out<event_days.len(){event_days[out]|=word<<bits;}
                    if bits!=0 && out+1<event_days.len(){event_days[out+1]|=word>>(64-bits);}
                }
            }
        }
        let n_patterns=profiles.len();
        let mut offsets=Vec::with_capacity(slots*n_patterns);
        for slot in 0..slots{
            for profile in &profiles{offsets.push(profile[slot]);}
        }
        (TransportChain{
            transports:IndexArray::owned(transports),
            first_departures:IndexArray::owned(first_departures),
            calendars:IndexArray::owned(calendars),
            patterns:IndexArray::owned(patterns),
            offsets:IndexArray::owned(offsets),
            n_patterns,
            event_days:IndexArray::owned(event_days),
        },mask_ids)
    }).collect()
}

pub(crate) struct TransportIndex {
    pub(crate) routes: Vec<Vec<TransportChain>>,
}

impl TransportIndex {
    pub(crate) fn chains(&self, route: RouteIdx) -> &[TransportChain] {
        &self.routes[route.idx()]
    }

    pub(crate) fn build(tt: &ZeroCopyTimetable<'_>) -> Self {
        let mut routes = Vec::with_capacity(tt.route_transport_ranges().len());
        for range in tt.route_transport_ranges() {
            // Existing files guarantee elapsed-time FIFO, not modulo-day FIFO.
            // Partition as Nigiri's loader/get_index.h does. Also keep the
            // event-day-offset vector equal within a chain: this preserves
            // elapsed ordering even for multi-day trips with differing runtimes.
            let mut groups = Vec::<Vec<TransportIdx>>::new();
            let mut by_day_offsets = HashMap::<Vec<i64>, Vec<usize>>::new();
            for id in range.from..range.to {
                let t = TransportIdx(id);
                let events = tt
                    .events_for_transport(t)
                    .expect("validated timing profile");
                if events.is_empty() {
                    continue;
                }
                let first = i64::from(tt.transport_first_dep_offset()[t.idx()].seconds());
                let days = events
                    .iter()
                    .map(|e| (first + i64::from(e.seconds())) / DAY)
                    .collect::<Vec<_>>();
                let candidates = by_day_offsets.entry(days).or_default();
                let chain = candidates.iter().copied().find(|&index| {
                    let last = *groups[index].last().unwrap();
                    let prev_first =
                        i64::from(tt.transport_first_dep_offset()[last.idx()].seconds());
                    tt.events_for_transport(last)
                        .unwrap()
                        .iter()
                        .zip(events)
                        .all(|(a, b)| {
                            (prev_first + i64::from(a.seconds())) % DAY
                                <= (first + i64::from(b.seconds())) % DAY
                        })
                });
                if let Some(index) = chain {
                    groups[index].push(t);
                } else {
                    candidates.push(groups.len());
                    groups.push(vec![t]);
                }
            }
            let mut chains = Vec::with_capacity(groups.len());
            for transports in groups {
                let slots = tt.events_for_transport(transports[0]).unwrap().len();
                let mut ids = HashMap::new();
                let mut profiles = Vec::new();
                let mut patterns = Vec::with_capacity(transports.len());
                let mut first_departures = Vec::with_capacity(transports.len());
                let mut calendars = Vec::with_capacity(transports.len());
                let max_days = transports
                    .iter()
                    .map(|&t| {
                        (i64::from(tt.transport_first_dep_offset()[t.idx()].seconds())
                            + i64::from(
                                tt.events_for_transport(t)
                                    .unwrap()
                                    .last()
                                    .unwrap()
                                    .seconds(),
                            ))
                            / DAY
                    })
                    .max()
                    .unwrap_or(0) as usize;
                let mut event_days =
                    vec![0u64; (tt.header().day_count as usize + max_days).div_ceil(64)];
                for &t in &transports {
                    let profile = tt.transport_timing_profile()[t.idx()];
                    let index = *ids.entry(profile.idx()).or_insert_with(|| {
                        profiles.push(tt.events_for_transport(t).unwrap());
                        profiles.len() - 1
                    });
                    patterns.push(index);
                    first_departures.push(tt.transport_first_dep_offset()[t.idx()].seconds());
                    let calendar = tt.transport_traffic_days()[t.idx()];
                    calendars.push(calendar);
                    let max_delta = (i64::from(*first_departures.last().unwrap())
                        + i64::from(
                            tt.events_for_transport(t)
                                .unwrap()
                                .last()
                                .unwrap()
                                .seconds(),
                        ))
                        / DAY;
                    // Nigiri rebuild_route_traffic_days: OR shifted calendars.
                    for shift in 0..=max_delta as usize {
                        for (wi, &word) in tt.bitfields()[calendar.idx()].words.iter().enumerate() {
                            let out = wi + shift / 64;
                            let bits = shift % 64;
                            if out < event_days.len() {
                                event_days[out] |= word << bits;
                            }
                            if bits != 0 && out + 1 < event_days.len() {
                                event_days[out + 1] |= word >> (64 - bits);
                            }
                        }
                    }
                }
                let n_patterns = profiles.len();
                let mut offsets = Vec::with_capacity(slots * n_patterns);
                for slot in 0..slots {
                    for profile in &profiles {
                        offsets.push(profile[slot].seconds());
                    }
                }
                chains.push(TransportChain {
                    transports: IndexArray::owned(transports),
                    first_departures: IndexArray::owned(first_departures),
                    patterns: IndexArray::owned(patterns),
                    offsets: IndexArray::owned(offsets),
                    n_patterns,
                    calendars: IndexArray::owned(calendars),
                    event_days: IndexArray::owned(event_days),
                });
            }
            routes.push(chains);
        }
        Self { routes }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_common::profile_compact::ProfileSearchState;
    use crate::routing_common::profile_search::StartLabel;
    use crate::routing_common::raptor_query::{Leg, Query, WalkingEndpoint};
    use crate::routing_common::timetable::*;
    use std::time::Duration;

    /// Profiles list absolute seconds from the vehicle's start-day midnight.
    fn fixture(profiles: &[Vec<u32>], days: &[Vec<usize>], day_count: u32) -> TimetableOwned {
        let mut tt = TimetableOwned::empty(20_000, day_count);
        tt.add_source("test", "calendar", "attempt").unwrap();
        let n = profiles[0].len() / 2 + 1;
        for loc in 0..n {
            tt.coordinates.push(Default::default());
            tt.location_id.push(Default::default());
            tt.location_name.push(Default::default());
            tt.location_source.push(SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(1);
            tt.location_transfer_seconds.push(0);
            tt.location_routes_offsets.push((loc + 1) as u32);
            tt.location_routes.push(RouteIdx(0));
            tt.footpaths_out_offsets.push(0);
            tt.footpaths_in_offsets.push(0);
            tt.route_stops
                .push(PackedStop::new(LocationIdx(loc as u32), true, true, true, true).unwrap());
        }
        tt.route_stop_offsets.push(n as u32);
        tt.route_transport_ranges.push(Range {
            from: 0,
            to: profiles.len() as u32,
        });
        tt.route_clasz.push(2);
        tt.route_section_clasz_offsets.push(0);
        tt.section_flag_offsets.push(0);
        let mut union = TrafficDays::default();
        for (i, (events, active)) in profiles.iter().zip(days).enumerate() {
            tt.timing_profile_events.extend(
                events
                    .iter()
                    .map(|e| Delta::from_seconds(e - events[0]).unwrap()),
            );
            tt.timing_profile_offsets
                .push(tt.timing_profile_events.len() as u32);
            tt.transport_timing_profile.push(TimingProfileIdx(i as u32));
            tt.transport_first_dep_offset
                .push(Delta::from_seconds(events[0]).unwrap());
            tt.transport_route.push(RouteIdx(0));
            tt.transport_initial_day_offset.push(0);
            tt.transport_to_trip_section_offsets.push(0);
            let mut calendar = TrafficDays::default();
            for &d in active {
                calendar.set(d, true).unwrap();
            }
            union.or_assign(&calendar);
            tt.transport_traffic_days
                .push(BitfieldIdx(tt.bitfields.len() as u32));
            tt.bitfields.push(calendar);
        }
        tt.route_traffic_days
            .push(BitfieldIdx(tt.bitfields.len() as u32));
        tt.bitfields.push(union);
        tt
    }

    #[test]
    fn event_day_intersection_handles_empty_and_word_boundaries(){
        let words=[1u64<<63,1u64<<1];
        assert!(!event_days_intersect(&words,-4,-1));
        assert!(!event_days_intersect(&words,0,62));
        assert!(event_days_intersect(&words,63,63));
        assert!(!event_days_intersect(&words,64,64));
        assert!(event_days_intersect(&words,64,65));
        assert!(event_days_intersect(&words,63,65));
        assert!(!event_days_intersect(&words,66,i64::MAX));
        assert!(!event_days_intersect(&words,1000,1001));
        assert!(!event_days_intersect(&words,65,63));
        assert!(!event_days_intersect(&[],0,100));
    }

    #[test]
    fn retained_service_days_filter_columns_and_overnight_events(){
        let bytes=fixture(&[vec![86_300,86_500,86_510,86_700]],&[vec![0,1,2]],3)
            .encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        // Two variants of the same original transport. Both board before
        // midnight, arrive the next UTC day, but have disjoint start days.
        let masks=[TrafficDays{words:[1,0,0,0,0,0,0,0]},
            TrafficDays{words:[4,0,0,0,0,0,0,0]}];
        let chains=consolidate_retained_trips_with_days(&tt,vec![
            (TransportIdx(0),vec![86_300,86_500],0),
            (TransportIdx(0),vec![86_300,86_700],1)],&masks);
        assert_eq!(chains.len(),1);
        let (chain,ids)=&chains[0];
        assert_eq!(ids,&vec![0,1]);
        let base=20_000*DAY;
        let select=|slot,ready,reverse,bound|{
            chain.select_filtered_column_with_index(&tt,slot,ready,reverse,bound,0,
                &mut RaptorStats::default(),|_,day,col|masks[ids[col] as usize].test(day))
        };
        let (first,col)=select(0,base,false,base+4*DAY).unwrap();
        assert_eq!((first.start_day,col),(0,0));
        let (next,col)=select(0,base+DAY,false,base+4*DAY).unwrap();
        assert_eq!((next.start_day,col),(2,1));
        let (last,col)=select(1,base+4*DAY,true,base).unwrap();
        assert_eq!((last.start_day,col,last.event),(2,1,base+2*DAY+86_700));
        let (previous,col)=select(1,base+2*DAY+600,true,base).unwrap();
        assert_eq!((previous.start_day,col,previous.event),(0,0,base+86_500));
    }

    #[test]
    fn consolidated_fifo_handles_unsorted_ids_overtaking_and_overnight() {
        // Synthetic reduced rows come from independent route IDs, so their
        // event order need not agree with the original TransportIdx order.
        let bytes=fixture(
            &[vec![50,150],vec![100,200],vec![120,210],vec![86_390,86_600]],
            &[vec![0,2],vec![0,1,2],vec![1],vec![0,2]],3
        ).encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let rows=vec![
            (TransportIdx(0),vec![100,200]),
            (TransportIdx(1),vec![50,150]),
            (TransportIdx(2),vec![120,180]), // overtakes transport 0
            (TransportIdx(3),vec![86_390,86_600]),
        ];
        let chains=consolidate_retained_trips(&tt,rows.clone());
        assert_eq!(chains.len(),3);
        let shared=&chains[0];
        assert_eq!(&*shared.transports,&[TransportIdx(1),TransportIdx(0)]);
        assert_eq!(shared.n_patterns,1);
        let base=20_000*DAY;
        // Verify both directions and a query-time route eligibility filter.
        for reverse in [false,true]{
            for slot in 0..2{
                for delta in [0,75,160,DAY+100,2*DAY+100,3*DAY+300]{
                    let ready=base+delta;
                    let limit=ready+if reverse{-4*DAY}else{4*DAY};
                    for excluded in [None,Some(TransportIdx(1))]{
                        let mut expected=Vec::new();
                        for (transport,events) in &rows{
                            if excluded==Some(*transport){continue;}
                            let cal=tt.transport_traffic_days()[transport.idx()];
                            for day in 0..3{
                                if !tt.bitfields()[cal.idx()].test(day){continue;}
                                let event=base+day as i64*DAY+i64::from(events[slot]);
                                if if reverse{event<=ready && event>=limit}else{event>=ready && event<=limit}{
                                    expected.push(event);
                                }
                            }
                        }
                        let expected=if reverse{expected.into_iter().max()}else{expected.into_iter().min()};
                        let found=chains.iter().filter_map(|chain|{
                            chain.select_filtered_column(&tt,slot,ready,reverse,limit,0,
                                &mut RaptorStats::default(),|transport,_|excluded!=Some(transport))
                                .map(|(selected,col)|{
                                    assert_eq!(chain.transports[col],selected.transport);
                                    selected.event
                                })
                        }).collect::<Vec<_>>();
                        let found=if reverse{found.into_iter().max()}else{found.into_iter().min()};
                        assert_eq!(found,expected,"reverse={reverse} slot={slot} delta={delta}");
                    }
                }
            }
        }
    }

    #[test]
    fn compact_columns_preserve_original_times_and_calendar_both_directions() {
        // Four original stops; remove stop 1 and the middle vehicle.
        let profiles=vec![
            vec![86_100,86_200,86_210,86_420,86_430,86_600],
            vec![86_110,86_220,86_230,86_440,86_450,86_620],
            vec![86_120,86_240,86_250,86_460,86_470,86_640],
        ];
        let days=vec![vec![0,2],vec![1],vec![0,1,2]];
        let bytes=fixture(&profiles,&days,3).encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let index=TransportIndex::build(&tt);
        let original=&index.chains(RouteIdx(0))[0];
        let compact=original.retained_columns(&[0,2,3],|t|t.0!=1).unwrap();
        assert_eq!(compact.transports.iter().map(|t|t.0).collect::<Vec<_>>(),vec![0,2]);
        for (col,t) in compact.transports.iter().enumerate() {
            for (slot,orig) in [0,3,4,5].into_iter().enumerate() {
                assert_eq!(compact.event_offset(col,slot),i64::from(profiles[t.idx()][orig]));
            }
        }
        let base=20_000*DAY;
        for reverse in [false,true] {
            for (slot,orig) in [0,3,4,5].into_iter().enumerate() {
                for delta in [0,86_115,86_435,DAY+300,2*DAY+86_200,3*DAY+300] {
                    let ready=base+delta;
                    let bound=ready+if reverse {-3*DAY}else{3*DAY};
                    let a=compact.select(&tt,slot,ready,reverse,bound,0,&mut RaptorStats::default());
                    let b=original.select_filtered(&tt,orig,ready,reverse,bound,0,&mut RaptorStats::default(),|t,_|t.0!=1);
                    assert_eq!(a,b);
                }
            }
        }
    }

    #[test]
    fn indexed_selection_matches_exhaustive_calendar_search_forward_and_reverse() {
        let profiles = vec![
            vec![60, 180, 200, 500],
            vec![100, 200, 220, 520],
            vec![86_300, 86_390, 86_410, 86_500],
            vec![86_350, 86_420, 86_450, 172_900], // different multi-day runtime
            vec![172_810, 172_830, 172_850, 172_880],
        ];
        let days = vec![
            vec![0, 2, 63, 64],
            vec![1, 3, 64, 65],
            vec![0, 1, 64, 65],
            vec![0, 63],
            vec![1, 65],
        ];
        let bytes = fixture(&profiles, &days, 66).encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let index = TransportIndex::build(&tt);
        let base = 20_000 * DAY;
        for reverse in [false, true] {
            for slot in 0..4 {
                for day in [-1, 0, 1, 2, 3, 4, 62, 63, 64, 65, 66, 67, 68] {
                    for second in [
                        0, 59, 60, 99, 100, 199, 200, 499, 500, 86_299, 86_300, 86_399,
                    ] {
                        let ready = base + day * DAY + second;
                        let bound = ready + if reverse { -3 * DAY } else { 3 * DAY };
                        let lb = 31;
                        for chain in index.chains(RouteIdx(0)) {
                            let actual = chain.select(
                                &tt,
                                slot,
                                ready,
                                reverse,
                                bound,
                                lb,
                                &mut RaptorStats::default(),
                            );
                            let mut expected = Vec::new();
                            for &t in &chain.transports {
                                for &d in &days[t.idx()] {
                                    let event =
                                        base + d as i64 * DAY + i64::from(profiles[t.idx()][slot]);
                                    if if reverse {
                                        event <= ready && event - i64::from(lb) >= bound
                                    } else {
                                        event >= ready && event + i64::from(lb) <= bound
                                    } {
                                        expected.push((event, t.0, d));
                                    }
                                }
                            }
                            expected.sort_unstable();
                            let expected = if reverse {
                                expected.last()
                            } else {
                                expected.first()
                            };
                            assert_eq!(
                                actual.map(|x| (x.event, x.transport.0, x.start_day)),
                                expected.copied(),
                                "reverse={reverse}, slot={slot}, day={day}, second={second}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn overnight_boarding_uses_previous_start_day_past_calendar_end() {
        let bytes = fixture(&[vec![86_300, 86_420, 86_430, 86_600]], &[vec![0]], 1)
            .encode()
            .unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000 * DAY;
        let q = Query {
            departure_unix_seconds: base + 86_425,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(1),
                seconds: 0,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 1000,
            allowed_modes: u16::MAX,
        };
        for reverse in [false, true] {
            let anchor = base + if reverse { 86_605 } else { 86_425 };
            let mut state =
                ProfileSearchState::new(&tt, &q, anchor, anchor, reverse, Duration::from_secs(2))
                    .unwrap();
            state
                .extend_starts(&tt, &q, &StartLabel::point(&q, anchor, reverse))
                .unwrap();
            let result = state.result();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].departure_unix_seconds, base + 86_430);
            assert_eq!(result[0].arrival_unix_seconds, base + 86_600);
            assert!(
                result[0]
                    .legs
                    .iter()
                    .any(|leg| matches!(leg, Leg::Ride { service_day: 0, .. }))
            );
        }
    }

    #[test]
    fn modulo_day_and_multiday_overtaking_are_separate_chains() {
        // Both vehicles have elapsed FIFO, but the later-start vehicle arrives
        // after midnight. A next-day earlier-start vehicle can overtake it.
        let bytes = fixture(
            &[vec![0, 100], vec![86_390, 86_600]],
            &[vec![0, 1], vec![0, 1]],
            2,
        )
        .encode()
        .unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let index = TransportIndex::build(&tt);
        assert_eq!(index.chains(RouteIdx(0)).len(), 2);
        let base = 20_000 * DAY;
        let q = Query {
            departure_unix_seconds: base + 86_385,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 0,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(1),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 1000,
            allowed_modes: u16::MAX,
        };
        let mut state = ProfileSearchState::new(
            &tt,
            &q,
            q.departure_unix_seconds,
            q.departure_unix_seconds,
            false,
            Duration::from_secs(2),
        )
        .unwrap();
        state
            .extend_starts(
                &tt,
                &q,
                &StartLabel::point(&q, q.departure_unix_seconds, false),
            )
            .unwrap();
        assert_eq!(
            state.result().iter().map(|j| j.arrival_unix_seconds).min(),
            Some(base + 86_500)
        );
    }

    #[test]
    fn bound_prunes_before_skipping_inactive_calendars() {
        let bytes = fixture(&[vec![100, 200], vec![200, 300]], &[vec![1], vec![0]], 2)
            .encode()
            .unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let index = TransportIndex::build(&tt);
        let base = 20_000 * DAY;
        let mut stats = RaptorStats::default();
        assert!(
            index.chains(RouteIdx(0))[0]
                .select(&tt, 0, base, false, base + 50, 0, &mut stats)
                .is_none()
        );
        assert_eq!(stats.transport_bound_prunes, 1);
        assert_eq!(stats.active_transport_days, 1); // reject before testing the inactive first transport
    }

    #[test]
    fn no_lookup_when_marked_stop_cannot_improve_onboard_transport() {
        let bytes = fixture(&[vec![100, 200, 200, 300]], &[vec![0]], 1)
            .encode()
            .unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000 * DAY;
        let q = Query {
            departure_unix_seconds: base,
            access: vec![
                WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                },
                WalkingEndpoint {
                    stop: LocationIdx(1),
                    seconds: 250,
                },
            ],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 1000,
            allowed_modes: u16::MAX,
        };
        let mut state =
            ProfileSearchState::new(&tt, &q, base, base, false, Duration::from_secs(2)).unwrap();
        state
            .extend_starts(&tt, &q, &StartLabel::point(&q, base, false))
            .unwrap();
        assert_eq!(state.stats().transport_lookup_calls, 1);
        assert_eq!(state.stats().transport_lookup_skipped_onboard, 1);
        assert_eq!(state.result()[0].arrival_unix_seconds, base + 300);
    }

    #[test]
    fn grouped_start_marks_only_its_own_stop_and_rejects_unimplemented_vias() {
        let bytes = fixture(&[vec![100, 200, 200, 300]], &[vec![0]], 1)
            .encode()
            .unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000 * DAY;
        let q = Query {
            departure_unix_seconds: base,
            access: vec![
                WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                },
                WalkingEndpoint {
                    stop: LocationIdx(1),
                    seconds: 0,
                },
            ],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 1000,
            allowed_modes: u16::MAX,
        };
        let mut state =
            ProfileSearchState::new(&tt, &q, base, base + 200, false, Duration::from_secs(2))
                .unwrap();
        let start = StartLabel {
            time_at_start: base + 100,
            time_at_stop: base + 100,
            stop: LocationIdx(0),
            via_state: 0,
        };
        state.extend_starts(&tt, &q, &[start, start]).unwrap();
        assert_eq!(state.stats().profile_anchor_events, 1);
        assert_eq!(state.stats().profile_start_labels, 1);
        assert_eq!(state.stats().marked_stops, 1);
        assert!(
            state
                .extend_starts(
                    &tt,
                    &q,
                    &[StartLabel {
                        via_state: 1,
                        ..start
                    }]
                )
                .is_err()
        );
    }

    #[test]
    fn boundary_search_dominates_waiting_at_unrelated_access_stop() {
        use crate::routing_common::profile_search::{ProfileOptions, route_profile_with_stats};
        // At start=100 the first platform reaches the destination at 300.
        // Starting outside the interval (>=151) at platform 1 reaches the same
        // vehicle at 200 and arrives at 300, so Nigiri suppresses start=100.
        let bytes = fixture(&[vec![100, 200, 200, 300]], &[vec![0]], 1)
            .encode()
            .unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000 * DAY;
        let q = Query {
            departure_unix_seconds: base + 100,
            access: vec![
                WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                },
                WalkingEndpoint {
                    stop: LocationIdx(1),
                    seconds: 0,
                },
            ],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 1000,
            allowed_modes: u16::MAX,
        };
        let options = ProfileOptions {
            search_window_seconds: 60,
            max_search_window_seconds: 60,
            min_itineraries: 1,
            max_journey_duration_seconds: 1000,
            ..Default::default()
        };
        let (journeys, stats) = route_profile_with_stats(&tt, &q, options, false).unwrap();
        assert_eq!(stats.profile_boundary_events, 1);
        assert_eq!(stats.round_copy_bytes, 0);
        // Recovery must not put a departure outside the allowed window back.
        assert!(journeys.is_empty());
    }

    #[test]
    fn multi_day_profile_matches_exhaustive_direct_trips_in_both_directions() {
        use crate::routing_common::profile_search::{
            ProfileOptions, departure_aware_pareto, route_profile_with_stats,
        };
        use crate::routing_common::raptor_query::Journey;
        let profiles = vec![
            vec![100, 200],
            vec![300, 410],
            vec![86390, 86600],
            vec![86401, 86450],
        ];
        let days = vec![vec![0, 2], vec![0, 1], vec![0, 1], vec![0, 2]];
        let bytes = fixture(&profiles, &days, 3).encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000 * DAY;
        for reverse in [false, true] {
            let reference = if reverse { base + 3 * DAY } else { base };
            let q = Query {
                departure_unix_seconds: reference,
                access: vec![WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 17,
                }],
                egress: vec![WalkingEndpoint {
                    stop: LocationIdx(1),
                    seconds: 23,
                }],
                direct_walk_seconds: None,
                max_boardings: 1,
                max_duration_seconds: 1000,
                allowed_modes: u16::MAX,
            };
            let options = ProfileOptions {
                search_window_seconds: 3 * 86400,
                max_search_window_seconds: 3 * 86400,
                min_itineraries: 16,
                max_journey_duration_seconds: 1000,
                ..Default::default()
            };
            let (actual, stats) = route_profile_with_stats(&tt, &q, options, reverse).unwrap();
            let mut expected = Vec::new();
            for (events, active) in profiles.iter().zip(&days) {
                for &day in active {
                    let dep = base + day as i64 * DAY + i64::from(events[0]) - 17;
                    let arr = base + day as i64 * DAY + i64::from(events[1]) + 23;
                    if if reverse {
                        arr >= base && arr <= base + 3 * DAY
                    } else {
                        dep >= base && dep <= base + 3 * DAY
                    } {
                        expected.push(Journey {
                            departure_unix_seconds: dep,
                            arrival_unix_seconds: arr,
                            boardings: 1,
                            legs: vec![],
                        });
                    }
                }
            }
            let signature = |v: Vec<Journey>| {
                let mut result = v
                    .iter()
                    .map(|j| {
                        (
                            j.departure_unix_seconds,
                            j.arrival_unix_seconds,
                            j.boardings,
                        )
                    })
                    .collect::<Vec<_>>();
                result.sort();
                result
            };
            assert!(!stats.profile_budget_exhausted);
            assert_eq!(stats.profile_fallback_searches, 0);
            assert_eq!(
                signature(departure_aware_pareto(actual)),
                signature(departure_aware_pareto(expected)),
                "reverse={reverse}"
            );
        }
    }

    #[test]
    fn route_scan_avoids_repeated_service_days_and_onboard_lookups() {
        use crate::routing_common::raptor_query::route_with_stats;
        let events = (0..38u32)
            .map(|slot| 100 + slot.div_ceil(2) * 10)
            .collect::<Vec<_>>();
        let bytes = fixture(&[events], &[(0..7).collect()], 7).encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000 * DAY;
        let q = Query {
            departure_unix_seconds: base,
            access: (0..19u32)
                .map(|stop| WalkingEndpoint {
                    stop: LocationIdx(stop),
                    seconds: if stop == 0 { 0 } else { 101 + stop * 10 },
                })
                .collect(),
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(19),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 7 * 86400,
            allowed_modes: u16::MAX,
        };
        let (reference, old_stats) = route_with_stats(&tt, &q).unwrap();
        let mut state =
            ProfileSearchState::new(&tt, &q, base, base, false, Duration::from_secs(2)).unwrap();
        state
            .extend_starts(&tt, &q, &StartLabel::point(&q, base, false))
            .unwrap();
        assert_eq!(
            state.result()[0].arrival_unix_seconds,
            reference[0].arrival_unix_seconds
        );
        assert_eq!(state.stats().transport_lookup_calls, 1);
        assert_eq!(state.stats().transport_lookup_skipped_onboard, 18);
        assert_eq!(state.stats().active_transport_days, 1);
        assert!(old_stats.active_transport_days >= 7);
        assert!(old_stats.transport_lookup_probes > state.stats().transport_lookup_probes * 20);
    }
}
