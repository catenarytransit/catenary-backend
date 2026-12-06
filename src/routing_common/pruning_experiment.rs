//! Request-local transfer costs and FILTRA configuration.
//! Synchronous HTTP/CLI/JSONL requests own the scope; Rayon workers explicitly inherit it.
use std::cell::Cell;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Variant { Main, ParametricFiltra }
#[derive(Clone, Copy, Debug)]
pub struct Config { pub variant: Variant, pub speed_mm_s: u32, pub active: bool }
impl Config {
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
        anyhow::ensure!(speed.is_finite() && (0.3..=10.0).contains(&speed), "invalid transfer speed");
        let filtra = match variant {
            "main" => false, "parametric-filtra" => true,
            _ => anyhow::bail!("unknown FILTRA variant: {variant}"),
        };
        Self::production(speed as f32, filtra)
    }
    pub fn wants_filtra(self) -> bool { self.variant == Variant::ParametricFiltra }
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
/// path components. Use a conservative duration multiplier until distances are stored.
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
