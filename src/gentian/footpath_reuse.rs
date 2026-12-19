//! Compiler-only cache of completed transfers. The timetable wire format is unchanged.
use super::{
    bus_footpath_pruning::BusCoverage,
    footpaths::{BusTransferLimit, OsrCandidateFile},
    footpath_spool::{DiskFootpaths, FootpathSpool},
    footpath_columns::IncomingFootpaths,
};
use anyhow::{Context, Result, ensure};
use catenary::routing_common::{
    route_manager::PlatformStopMeta,
    timetable::{LocationIdx, PackedFootpath, TimetableOwned, ZeroCopyTimetable},
    timetable_mmap::{MappedTimetable, resolve_published},
};
use std::{collections::HashMap, fs, io::Write, path::Path};

// Bump when matching, routing, closure, or pruning semantics change, including
// changes to the native OSR implementation that affect its results.
const VERSION: &[u8] = b"gentian-footpath-cache-v1";
type StopKey<'a> = (&'a str, &'a str, &'a str, &'a str);

pub(super) struct LocationMapping {
    pub old_to_new: Vec<usize>,
    pub new_to_old: Vec<usize>,
}

impl LocationMapping {
    fn identity(n: usize) -> Self {
        Self { old_to_new: (0..n).collect(), new_to_old: (0..n).collect() }
    }

    // A feed replacement normally changes its attempt ID. Match unique
    // (chateau, feed, GTFS stop ID) keys across attempts. When active attempts
    // overlap, allow only exact attempt matches; never guess between copies.
    fn between<'a>(
        old: impl Iterator<Item = Result<StopKey<'a>>>,
        new: impl Iterator<Item = Result<StopKey<'a>>>,
        n: usize,
    ) -> Result<Self> {
        let mut stable = HashMap::with_capacity(n);
        let mut exact = HashMap::new();
        for (i, key) in new.enumerate() {
            let (c, f, a, s) = key?;
            ensure!(i < n, "new location count mismatch");
            use std::collections::hash_map::Entry;
            match stable.entry((c, f, s)) {
                Entry::Vacant(entry) => { entry.insert(Some((i, a))); }
                Entry::Occupied(mut entry) => {
                    if let Some((previous, attempt)) = entry.get_mut().take() {
                        exact.insert((c, f, attempt, s), previous);
                    }
                    ensure!(exact.insert((c, f, a, s), i).is_none(), "duplicate exact location key");
                }
            }
        }
        let mut old_to_new = Vec::with_capacity(n);
        let mut new_to_old = vec![usize::MAX; n];
        for (i, key) in old.enumerate() {
            let (c, f, a, s) = key?;
            let new_index = match stable.get(&(c, f, s)) {
                Some(Some((j, _))) => *j,
                Some(None) => *exact.get(&(c, f, a, s))
                    .context("ambiguous stop across active feed attempts")?,
                None => anyhow::bail!("stop added, removed, or reassigned"),
            };
            ensure!(i < n && new_to_old[new_index] == usize::MAX, "location mapping is not bijective");
            old_to_new.push(new_index);
            new_to_old[new_index] = i;
        }
        ensure!(old_to_new.len() == n && new_to_old.iter().all(|&i| i != usize::MAX), "location set changed");
        Ok(Self { old_to_new, new_to_old })
    }

    fn from_timetables(old: &ZeroCopyTimetable<'_>, new: &TimetableOwned) -> Result<Self> {
        let n = new.coordinates.len();
        ensure!(old.coordinates().len() == n, "location count changed");
        let old_keys = (0..n).map(|i| {
            let (c, f, a) = old.source(old.location_source()[i]).context("invalid old source")?;
            Ok((c, f, a, old.get_string(old.location_id()[i]).context("invalid old stop ID")?))
        });
        let new_keys = (0..n).map(|i| {
            let s = &new.sources[new.location_source[i].idx()];
            Ok((
                new.string(s.chateau).context("invalid new chateau")?,
                new.string(s.onestop_feed_id).context("invalid new feed")?,
                new.string(s.attempt_id).context("invalid new attempt")?,
                new.string(new.location_id[i]).context("invalid new stop ID")?,
            ))
        });
        Self::between(old_keys, new_keys, n)
    }
}

pub(super) fn number(h: &mut blake3::Hasher, value: usize) {
    h.update(&(value as u64).to_le_bytes());
}

pub(super) fn bytes(h: &mut blake3::Hasher, value: &[u8]) {
    number(h, value.len());
    h.update(value);
}

pub(super) fn pairs(
    h: &mut blake3::Hasher,
    values: impl Iterator<Item = (usize, usize)>,
    mapping: &LocationMapping,
) {
    let mut canonical: Vec<_> = values
        .map(|(a, b)| (mapping.new_to_old[a], mapping.new_to_old[b]))
        .collect();
    canonical.sort_unstable();
    number(h, canonical.len());
    for (a, b) in canonical {
        number(h, a);
        number(h, b);
    }
}

pub(super) struct Inputs<'a> {
    pub tt: &'a TimetableOwned,
    pub platforms: &'a [PlatformStopMeta],
    pub graph: [u8; 32],
    pub max_seconds: u32,
    pub candidate_meters: f64,
    pub bus_limit: Option<&'a BusTransferLimit>,
    pub bus_coverage: Option<&'a BusCoverage>,
}

impl Inputs<'_> {
    fn fingerprint(&self, mapping: &LocationMapping) -> Result<[u8; 32]> {
        let mut h = blake3::Hasher::new();
        bytes(&mut h, VERSION);
        h.update(&self.graph);
        h.update(&self.max_seconds.to_le_bytes());
        h.update(&self.candidate_meters.to_bits().to_le_bytes());
        number(&mut h, mapping.old_to_new.len());
        let tt = self.tt;
        for &i in &mapping.old_to_new {
            let source = &tt.sources[tt.location_source[i].idx()];
            for r in [source.chateau, source.onestop_feed_id, tt.location_id[i], tt.location_name[i]] {
                bytes(&mut h, tt.string(r).context("invalid location string")?.as_bytes());
            }
            h.update(&tt.coordinates[i].lat.to_bits().to_le_bytes());
            h.update(&tt.coordinates[i].lon.to_bits().to_le_bytes());
            h.update(&[tt.location_type[i]]);
            let parent = tt.location_parent[i];
            number(&mut h, if parent == LocationIdx::INVALID { usize::MAX } else { mapping.new_to_old[parent.idx()] });
            let meta = &self.platforms[i];
            bytes(&mut h, meta.platform_code.as_bytes());
            // Match exactly the string sent to OSR, including its ordering.
            bytes(&mut h, meta.route_names.join("\u{1f}").as_bytes());
        }
        h.update(&[u8::from(self.bus_limit.is_some()), u8::from(self.bus_coverage.is_some())]);
        if let Some(limit) = self.bus_limit {
            limit.hash_reuse_inputs(&mut h, mapping);
        }
        if let Some(coverage) = self.bus_coverage {
            coverage.hash_reuse_inputs(&mut h, mapping);
        }
        // Dates, trips, traffic masks and timings are deliberately excluded.
        // Any effect these have on footpath pruning is captured above.
        Ok(*h.finalize().as_bytes())
    }

    pub fn current_fingerprint(&self) -> Result<[u8; 32]> {
        self.fingerprint(&LocationMapping::identity(self.tt.coordinates.len()))
    }

    pub fn previous(&self, output: &Path) -> Result<ReusePlan> {
        let path = resolve_published(output)?;
        let fingerprint = fs::read(path.with_extension("footpath-cache.bin"))
            .context("no validated footpath cache manifest; run a full build first")?;
        let timetable = MappedTimetable::open(&path)?;
        let old = timetable.view()?;
        ensure!(old.osr_match_graphs().len() == 1 && old.osr_match_graphs()[0].fingerprint == self.graph,
            "OSR graph identity changed");
        let mapping = LocationMapping::from_timetables(&old, self.tt)?;
        ensure!(fingerprint.as_slice() == self.fingerprint(&mapping)?.as_slice(),
            "footpath generation inputs changed");
        Ok(ReusePlan { timetable, mapping })
    }
}

pub(super) fn write_manifest(output: &Path, fingerprint: [u8; 32]) -> Result<()> {
    // The staged generation is private until TimetableGeneration::commit.
    // Sync this optional member too; older generations without it are misses.
    let mut file = fs::File::create(output.with_extension("footpath-cache.bin"))?;
    file.write_all(&fingerprint)?;
    file.sync_all()?;
    Ok(())
}

pub(super) fn remap_row(
    row: &[PackedFootpath],
    mapping: &LocationMapping,
    output: &mut Vec<(u32, u32)>,
) {
    output.clear();
    output.extend(row.iter().map(|p| (mapping.old_to_new[p.target().idx()] as u32, p.seconds())));
    output.sort_unstable_by_key(|&(to, seconds)| (seconds, to));
}

pub(super) struct ReusePlan {
    timetable: MappedTimetable,
    mapping: LocationMapping,
}

impl ReusePlan {
    pub fn remap(
        self,
        tt: &mut TimetableOwned,
        scratch: &Path,
    ) -> Result<(DiskFootpaths, OsrCandidateFile, IncomingFootpaths)> {
        let old = self.timetable.view()?;
        let mut outgoing = FootpathSpool::create(scratch, self.mapping.new_to_old.len())?;
        let mut row = Vec::new();
        for &i in &self.mapping.new_to_old {
            remap_row(old.footpaths_from(LocationIdx(i as u32)), &self.mapping, &mut row);
            outgoing.append(&row)?;
        }
        let outgoing = outgoing.finish()?;
        let incoming = IncomingFootpaths::remap(&old, &self.mapping, scratch)?;
        ensure!(outgoing.edge_count() == incoming.count(), "cached in/out edge counts differ");
        tt.footpaths_out_offsets = outgoing.offsets().to_vec();
        tt.footpaths_in_offsets = incoming.offsets().to_vec();
        let candidates = OsrCandidateFile::remap(&old, &self.mapping, tt, scratch)?;
        eprintln!("Gentian: reused {} directed footpaths across {} mapped locations",
            outgoing.edge_count(), self.mapping.new_to_old.len());
        Ok((outgoing, candidates, incoming))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations_remap_across_new_attempts_and_source_order() {
        let old = [("a", "f", "old", "same"), ("b", "f", "old", "same"), ("a", "f", "old", "second")];
        let new = [("a", "f", "new", "second"), ("b", "f", "new", "same"), ("a", "f", "new", "same")];
        let map = LocationMapping::between(old.into_iter().map(Ok), new.into_iter().map(Ok), 3).unwrap();
        assert_eq!(map.old_to_new, vec![2, 1, 0]);
        assert_eq!(map.new_to_old, vec![2, 1, 0]);
        let edges = [PackedFootpath::new(LocationIdx(0), 15).unwrap(), PackedFootpath::new(LocationIdx(1), 15).unwrap()];
        let mut row = Vec::new();
        remap_row(&edges, &map, &mut row);
        assert_eq!(row, vec![(1, 15), (2, 15)]);
    }

    #[test]
    fn overlapping_attempts_require_exact_identity() {
        let old = [("a", "f", "old", "s"), ("a", "f", "older", "s")];
        let new = [("a", "f", "older", "s"), ("a", "f", "old", "s")];
        let map = LocationMapping::between(old.into_iter().map(Ok), new.into_iter().map(Ok), 2).unwrap();
        assert_eq!(map.old_to_new, vec![1, 0]);
        let changed = [("a", "f", "new", "s"), ("a", "f", "older", "s")];
        assert!(LocationMapping::between(old.into_iter().map(Ok), changed.into_iter().map(Ok), 2).is_err());
        let removed = [("a", "f", "old", "s"), ("a", "f", "older", "different")];
        assert!(LocationMapping::between(old.into_iter().map(Ok), removed.into_iter().map(Ok), 2).is_err());
    }

    #[test]
    fn remap_roundtrip_preserves_new_horizon_and_attempt() {
        use catenary::routing_common::timetable::{
            Coordinate, ExternalTimetableSection, OsrLocationMatch, OsrMatchGraph, OsrWayCandidate,
        };
        use catenary::routing_common::timetable_mmap::{publish, publish_with_external_sections};

        fn fixture(day: i32, attempt: &str, ids: &[&str]) -> TimetableOwned {
            let mut tt = TimetableOwned::empty(day, 10);
            let source = tt.add_source("c", "feed", attempt).unwrap();
            for &id in ids {
                let r = tt.add_string(id).unwrap();
                tt.location_id.push(r);
                tt.location_name.push(r);
                tt.location_source.push(source);
                tt.coordinates.push(Coordinate { lat: if id == "a" { 10.0 } else { 11.0 }, lon: 20.0 });
                tt.location_parent.push(LocationIdx::INVALID);
                tt.location_type.push(1);
                tt.location_transfer_seconds.push(120);
                tt.location_routes_offsets.push(0);
                tt.footpaths_out_offsets.push(0);
                tt.footpaths_in_offsets.push(0);
            }
            tt
        }
        let root = std::env::temp_dir().join(format!("gentian-reuse-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("old.bin");
        let mut old = fixture(20_000, "old", &["a", "b"]);
        old.footpaths_out_offsets = vec![0, 1, 1];
        old.footpaths_out = vec![PackedFootpath::new(LocationIdx(1), 42).unwrap()];
        old.footpaths_in_offsets = vec![0, 0, 1];
        old.footpaths_in = vec![PackedFootpath::new(LocationIdx(0), 42).unwrap()];
        old.osr_match_graphs.push(OsrMatchGraph {
            fingerprint: [7; 32], node_count: 3, way_count: 2, raw_radius_meters: 250.0, reserved: 0,
        });
        old.osr_location_matches = vec![
            OsrLocationMatch { level: -1.0, platform_index: 0 },
            OsrLocationMatch { level: 0.0, platform_index: u32::MAX },
        ];
        old.osr_candidate_offsets = vec![0, 1, 1];
        old.osr_candidates.push(OsrWayCandidate {
            distance_to_way: 3.5, way_index: 1, left_node: 2, left_distance: 4.25,
            right_node: u32::MAX, right_distance: 0.0,
        });
        let platforms = vec![PlatformStopMeta::default(); 2];
        fn inputs<'a>(tt: &'a TimetableOwned, platforms: &'a [PlatformStopMeta]) -> Inputs<'a> {
            Inputs { tt, platforms, graph: [7; 32], max_seconds: 900, candidate_meters: 1200.0, bus_limit: None, bus_coverage: None }
        }
        publish(&old, &path).unwrap();
        write_manifest(&path, inputs(&old, &platforms).current_fingerprint().unwrap()).unwrap();
        let mut new = fixture(20_005, "new", &["b", "a"]);
        new.day_count = 20;
        let mut changed_platforms = platforms.clone();
        changed_platforms[0].platform_code = "changed".into();
        assert!(inputs(&new, &changed_platforms).previous(&path).is_err());
        new.coordinates[0].lat += 0.1;
        assert!(inputs(&new, &platforms).previous(&path).is_err());
        new.coordinates[0].lat = 11.0;

        let plan = inputs(&new, &platforms).previous(&path).unwrap();
        let (out, candidates, incoming) = plan.remap(&mut new, &root).unwrap();
        let sections = [
            candidates.section(),
            ExternalTimetableSection { name: "footpaths_out", path: out.scratch_path(), count: u64::from(out.edge_count()) },
            ExternalTimetableSection { name: "footpaths_in", path: incoming.path(), count: u64::from(incoming.count()) },
        ];
        let new_path = root.join("new.bin");
        publish_with_external_sections(&new, &new_path, &sections).unwrap();
        let mapped = MappedTimetable::open(&new_path).unwrap();
        let view = mapped.view().unwrap();
        assert_eq!(view.header().first_utc_day, 20_005);
        assert_eq!(view.header().day_count, 20);
        assert_eq!(view.source(new.location_source[0]).unwrap().2, "new");
        assert_eq!(view.footpaths_from(LocationIdx(1)), &[PackedFootpath::new(LocationIdx(0), 42).unwrap()]);
        assert_eq!(view.footpaths_to(LocationIdx(0)), &[PackedFootpath::new(LocationIdx(1), 42).unwrap()]);
        assert!(view.footpaths_from(LocationIdx(0)).is_empty());
        assert_eq!(view.osr_location_matches()[1].level, -1.0);
        assert_eq!(view.osr_candidates_for(LocationIdx(1))[0].way_index, 1);
        assert!(view.osr_candidates_for(LocationIdx(0)).is_empty());
        drop(mapped);
        drop(out);
        drop(incoming);
        drop(candidates);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn calendar_horizon_does_not_invalidate_physical_graph() {
        let old = TimetableOwned::empty(20_000, 365);
        let new = TimetableOwned::empty(20_100, 366);
        let digest = |tt: &TimetableOwned, graph| Inputs {
            tt, platforms: &[], graph, max_seconds: 900, candidate_meters: 1200.0,
            bus_limit: None, bus_coverage: None,
        }.current_fingerprint().unwrap();
        assert_eq!(digest(&old, [1; 32]), digest(&new, [1; 32]));
        assert_ne!(digest(&old, [1; 32]), digest(&new, [2; 32]));
    }
}
