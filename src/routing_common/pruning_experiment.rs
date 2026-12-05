//! Request-local transfer costs and experimental pruning configuration.
//! Synchronous HTTP/CLI/JSONL requests own the scope; Rayon workers explicitly inherit it.
use std::cell::Cell;
use crate::routing_common::timetable::{RouteIdx, TransportIdx, ZeroCopyTimetable};
use std::collections::HashSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Variant { Main, Single, Multi, Window, Blocks, Range, Calendar, Ultra, Filtra, Combined, Legacy, ParametricLegacy, PrecomputedMulti, ParametricFiltra, RoutePosition, ActiveColumns, Hybrid, AllPrecomputed }
#[derive(Clone, Copy, Debug)]
pub struct Config { pub variant: Variant, pub speed_mm_s: u32, pub active: bool }
impl Config {
    /// Support the existing HTTP range independently of FILTRA availability.
    pub fn production(speed: f32, filtra: bool) -> anyhow::Result<Self> {
        anyhow::ensure!(speed.is_finite() && (0.3..=10.0).contains(&speed),
            "pedestrianSpeed must be between 0.3 and 10.0 m/s");
        Ok(Self {
            variant: if filtra { Variant::ParametricFiltra } else { Variant::Main },
            speed_mm_s: (f64::from(speed) * 1000.0).round() as u32,
            active: true,
        })
    }
    pub fn parse(variant: &str, speed: f64) -> anyhow::Result<Self> {
        anyhow::ensure!(speed.is_finite() && (0.5..=2.0).contains(&speed), "benchmark transfer speed outside 0.5..=2.0");
        let variant = match variant {
            "main" => Variant::Main, "single" => Variant::Single, "multi" => Variant::Multi,
            "window" => Variant::Window, "blocks" => Variant::Blocks, "route-range" => Variant::Range,
            "calendar" => Variant::Calendar, "ultra-inspired" => Variant::Ultra,
            "filtra-inspired" => Variant::Filtra, "combined" => Variant::Combined,
            "legacy" => Variant::Legacy,
            "parametric-legacy" => Variant::ParametricLegacy,
            "precomputed-multi" => Variant::PrecomputedMulti,
            "parametric-filtra" => Variant::ParametricFiltra,
            "route-position" => Variant::RoutePosition,
            "active-columns" => Variant::ActiveColumns,
            "hybrid" => Variant::Hybrid,
            "all-precomputed" => Variant::AllPrecomputed,
            _ => anyhow::bail!("unknown pruning variant: {variant}"),
        };
        let speed_mm_s = (speed * 1000.0).round() as u32;
        anyhow::ensure!(variant != Variant::Legacy || speed_mm_s == 1200, "legacy graph is only valid at nominal speed");
        Ok(Self { variant, speed_mm_s, active: true })
    }
    pub fn positions(self) -> bool { matches!(self.variant, Variant::RoutePosition | Variant::AllPrecomputed) }
    pub fn active_columns(self) -> bool { matches!(self.variant, Variant::ActiveColumns | Variant::AllPrecomputed) }
    pub fn precomputed_graph(self) -> bool { matches!(self.variant, Variant::ParametricLegacy | Variant::PrecomputedMulti | Variant::ParametricFiltra | Variant::Hybrid | Variant::AllPrecomputed) }
    pub fn wants_filtra(self) -> bool { matches!(self.variant, Variant::ParametricFiltra | Variant::Hybrid | Variant::AllPrecomputed) }
    pub fn blocks(self) -> bool { matches!(self.variant, Variant::Blocks | Variant::Combined) }
    pub fn range(self) -> bool { matches!(self.variant, Variant::Range | Variant::Combined) }
    pub fn calendar(self) -> bool { matches!(self.variant, Variant::Calendar | Variant::Combined) }
    pub fn gap(self) -> bool { matches!(self.variant, Variant::Single | Variant::Multi | Variant::Combined) }
    pub fn event(self) -> bool { matches!(self.variant, Variant::Window | Variant::Ultra | Variant::Filtra) }
}
const DEFAULT: Config = Config { variant: Variant::Main, speed_mm_s: 1200, active: false };
thread_local! { static CURRENT: Cell<Config> = const { Cell::new(DEFAULT) }; }
pub fn config() -> Config { CURRENT.with(Cell::get) }
pub fn scoped<T>(cfg: Config, f: impl FnOnce() -> T) -> T {
    struct Restore(Config);
    impl Drop for Restore { fn drop(&mut self) { CURRENT.with(|c| c.set(self.0)); } }
    let old = CURRENT.with(|c| c.replace(cfg));
    let _guard = Restore(old);
    f()
}
/// v5 stores integer nominal seconds, not distance or speed-independent OSR
/// path components. This is an explicitly experimental duration multiplier.
pub(crate) fn walk_seconds(raw: u32) -> u32 {
    walk_seconds_at(raw, config().speed_mm_s)
}
pub(crate) fn walk_seconds_at(raw: u32, speed_mm_s: u32) -> u32 {
    (u64::from(raw) * 1200).div_ceil(u64::from(speed_mm_s)).min(u64::from(u32::MAX)) as u32
}
/// A lower bound from the nominal graph remains optimistic after slowing.
/// For faster walking, scaling the *whole* nominal shortest-path bound down
/// (including transit and endpoint weights) is conservative. Infinity may
/// reflect the finite Dial horizon, so weaken it to zero in this case.
pub(crate) fn lower_bound(raw: u32) -> u32 {
    let speed = config().speed_mm_s;
    if speed <= 1200 { raw } else if raw == u32::MAX { 0 } else {
        (u64::from(raw) * 1200 / u64::from(speed)) as u32
    }
}
/// Adjacent maximum departure/arrival gaps, accumulated as upper bounds.
/// Each route retains occurrence positions, including repeated stops.
pub(crate) struct GapIndex { routes: Vec<Option<(Vec<u64>, Vec<u64>)>> }
impl GapIndex {
    pub(crate) fn build(tt: &ZeroCopyTimetable<'_>) -> Self {
        let mut routes = Vec::with_capacity(tt.route_transport_ranges().len());
        for (r, range) in tt.route_transport_ranges().iter().enumerate() {
            let n = tt.stops_on(RouteIdx(r as u32)).len();
            let mut dep = vec![0u64; n];
            let mut arr = vec![0u64; n];
            let mut seen = HashSet::new();
            let mut valid = false;
            let mut bad = false;
            for i in range.from..range.to {
                let t = TransportIdx(i);
                if !seen.insert(tt.transport_timing_profile()[t.idx()]) { continue; }
                let Some(events) = tt.events_for_transport(t) else { bad = true; break };
                valid = true;
                for j in 1..n {
                    if j+1 < n {
                        let Some(g) = events[2*j].seconds().checked_sub(events[2*(j-1)].seconds()) else { bad=true; break };
                        dep[j] = dep[j].max(u64::from(g));
                    }
                    if j >= 2 {
                        let Some(g) = events[2*j-1].seconds().checked_sub(events[2*j-3].seconds()) else { bad=true; break };
                        arr[j] = arr[j].max(u64::from(g));
                    }
                }
            }
            for j in 1..n { dep[j] += dep[j-1]; arr[j] += arr[j-1]; }
            routes.push((valid && !bad).then_some((dep, arr)));
        }
        Self { routes }
    }
    pub(crate) fn gap(&self, r: RouteIdx, a: usize, b: usize, reverse: bool) -> Option<u64> {
        let (dep, arr) = self.routes.get(r.idx())?.as_ref()?;
        if reverse { arr.get(a)?.checked_sub(*arr.get(b)?) } else { dep.get(b)?.checked_sub(*dep.get(a)?) }
    }
    pub(crate) fn heap_bytes(&self) -> usize {
        self.routes.capacity()*std::mem::size_of::<Option<(Vec<u64>,Vec<u64>)>>()
            + self.routes.iter().flatten().map(|(a,b)| (a.capacity()+b.capacity())*8).sum::<usize>()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scope_restores_and_scales_with_integer_rounding() {
        let c = Config::parse("multi", 2.0).unwrap();
        assert_eq!(walk_seconds(101),101);
        scoped(c, || { assert_eq!(walk_seconds(101),61); assert_eq!(lower_bound(101),60); assert_eq!(lower_bound(u32::MAX),0); });
        assert_eq!(walk_seconds(101),101);
        scoped(Config::parse("main",0.5).unwrap(), || { assert_eq!(walk_seconds(101),243); assert_eq!(lower_bound(101),101); });
        assert!(Config::parse("legacy",1.8).is_err());
    }
}

#[cfg(test)]
mod production_speed_tests {
    use super::*;
    #[test]
    fn arbitrary_production_speeds_and_scope_restore() {
        for (speed,key,expected) in [(0.3,300,400),(0.73,730,165),
            (1.19,1190,101),(1.37,1370,88),(10.0,10000,12)] {
            let cfg = Config::production(speed,true).unwrap();
            assert_eq!(cfg.speed_mm_s,key);
            assert_eq!(cfg.variant,Variant::ParametricFiltra);
            scoped(cfg, || {
                assert_eq!(walk_seconds(100),expected);
                scoped(Config::production(1.2,false).unwrap(), || assert_eq!(walk_seconds(100),100));
                assert_eq!(walk_seconds(100),expected);
            });
            assert_eq!(walk_seconds(100),100);
        }
        assert!(Config::production(f32::NAN,true).is_err());
        assert!(Config::production(0.29,true).is_err());
        assert!(Config::production(10.1,true).is_err());
    }
}
