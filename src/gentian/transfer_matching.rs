//! Native platform-aware endpoint preparation with disk-backed match buckets.
//! Native indexes are private to one verified graph snapshot. They never enter
//! the published timetable as Avens indexes or an untyped persistent cache.
use anyhow::{Context, Result, ensure};
use catenary::routing_common::{route_manager::PlatformStopMeta, timetable::TimetableOwned};
use memmap2::{Mmap, MmapOptions};
use osr_ffi::{Profile, ffi};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{BufWriter, Read, Seek, Write};
use std::path::{Component, Path, PathBuf};

#[derive(Debug)]
pub struct StopMatch {
    pub coordinate: ffi::Coordinate,
    pub origin: ffi::RawMatchResult,
    pub destination: ffi::RawMatchResult,
}

impl StopMatch {
    pub fn heap_bytes(&self) -> usize {
        fn raw_bytes(raw: &ffi::RawMatchResult) -> usize {
            raw.offsets.capacity() * 4
                + raw.level_codes.capacity()
                + raw.distance_to_way.capacity() * 4
                + raw.way_indices.capacity() * 4
                + raw.nodes.capacity() * std::mem::size_of::<ffi::MatchedNodes>()
        }
        std::mem::size_of::<Self>() + raw_bytes(&self.origin) + raw_bytes(&self.destination)
    }

    fn write(&self, writer: &mut impl Write) -> Result<u64> {
        writer.write_all(&self.coordinate.lat.to_le_bytes())?;
        writer.write_all(&self.coordinate.lon.to_le_bytes())?;
        writer.write_all(&self.coordinate.level.to_le_bytes())?;
        writer.write_all(&[u8::from(self.coordinate.has_level)])?;
        let mut bytes = 21u64;
        for raw in [&self.origin, &self.destination] {
            ensure!(
                raw.has_valid_shape() && raw.level_codes.len() == 1,
                "native endpoint preparation must return exactly one bucket"
            );
            writer.write_all(&raw.level_codes)?;
            writer.write_all(&u32::try_from(raw.nodes.len())?.to_le_bytes())?;
            bytes += 5;
            for ((distance, way), nodes) in raw
                .distance_to_way
                .iter()
                .zip(&raw.way_indices)
                .zip(&raw.nodes)
            {
                writer.write_all(&distance.to_le_bytes())?;
                writer.write_all(&way.to_le_bytes())?;
                for node in [&nodes.left, &nodes.right] {
                    writer.write_all(&node.node_index.to_le_bytes())?;
                    writer.write_all(&node.distance_to_node.to_le_bytes())?;
                    writer.write_all(&node.cost.to_le_bytes())?;
                }
                bytes += 32;
            }
        }
        Ok(bytes)
    }

    fn read(mut bytes: &[u8]) -> Result<Self> {
        fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
            ensure!(bytes.len() >= N, "truncated native endpoint scratch record");
            let out = bytes[..N].try_into().unwrap();
            *bytes = &bytes[N..];
            Ok(out)
        }
        let coordinate = ffi::Coordinate {
            lat: f64::from_le_bytes(take(&mut bytes)?),
            lon: f64::from_le_bytes(take(&mut bytes)?),
            level: f32::from_le_bytes(take(&mut bytes)?),
            has_level: match take::<1>(&mut bytes)?[0] {
                0 => false,
                1 => true,
                _ => anyhow::bail!("invalid native endpoint level flag"),
            },
        };
        fn raw(bytes: &mut &[u8]) -> Result<ffi::RawMatchResult> {
            let level = take::<1>(bytes)?[0];
            let count = u32::from_le_bytes(take(bytes)?) as usize;
            ensure!(
                count <= bytes.len() / 32,
                "invalid endpoint candidate count"
            );
            let mut out = ffi::RawMatchResult {
                offsets: vec![0, u32::try_from(count)?],
                level_codes: vec![level],
                distance_to_way: Vec::with_capacity(count),
                way_indices: Vec::with_capacity(count),
                nodes: Vec::with_capacity(count),
            };
            for _ in 0..count {
                out.distance_to_way.push(f32::from_le_bytes(take(bytes)?));
                out.way_indices.push(u32::from_le_bytes(take(bytes)?));
                let node = |bytes: &mut &[u8]| -> Result<ffi::MatchedNode> {
                    Ok(ffi::MatchedNode {
                        node_index: u32::from_le_bytes(take(bytes)?),
                        distance_to_node: f32::from_le_bytes(take(bytes)?),
                        cost: u32::from_le_bytes(take(bytes)?),
                    })
                };
                out.nodes.push(ffi::MatchedNodes {
                    left: node(bytes)?,
                    right: node(bytes)?,
                });
            }
            Ok(out)
        }
        let out = Self {
            coordinate,
            origin: raw(&mut bytes)?,
            destination: raw(&mut bytes)?,
        };
        ensure!(bytes.is_empty(), "trailing native endpoint scratch bytes");
        Ok(out)
    }
}

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct PreparationStats {
    pub stops: usize,
    pub platform_matched_stops: usize,
    pub unmatched_origins: usize,
    pub unmatched_destinations: usize,
    pub scratch_bytes: u64,
    pub largest_decoded_record_bytes: usize,
}

/// Immutable private scratch. The index is also mapped, not an O(stops) heap Vec.
pub struct MatchStore {
    data: Option<Mmap>,
    offsets: Mmap,
    _scratch: Scratch,
    pub stats: PreparationStats,
    max_record_bytes: usize,
}

impl MatchStore {
    pub fn read(&self, stop: u32) -> Result<StopMatch> {
        let i = stop as usize;
        ensure!(i < self.stats.stops, "endpoint stop index out of range");
        let start = u64::from_le_bytes(self.offsets[i * 8..i * 8 + 8].try_into().unwrap());
        let end = u64::from_le_bytes(self.offsets[i * 8 + 8..i * 8 + 16].try_into().unwrap());
        ensure!(
            end >= start && end - start <= self.max_record_bytes as u64,
            "endpoint scratch record exceeds matching budget"
        );
        let data = self.data.as_ref().context("empty endpoint scratch data")?;
        let bytes = data
            .get(usize::try_from(start)?..usize::try_from(end)?)
            .context("endpoint scratch offset outside data")?;
        StopMatch::read(bytes)
    }
}

pub fn prepare(
    router: &ffi::Router,
    tt: &TimetableOwned,
    metadata: &[PlatformStopMeta],
    scratch_root: &Path,
    max_record_bytes: usize,
) -> Result<MatchStore> {
    ensure!(
        tt.coordinates.len() == metadata.len(),
        "GTFS platform metadata count mismatch"
    );
    fs::create_dir_all(scratch_root)?;
    let scratch = Scratch(scratch_root.join(format!("gentian-matches-{}", uuid::Uuid::new_v4())));
    fs::create_dir(&scratch.0)?;
    let data_path = scratch.0.join("matches.bin");
    let index_path = scratch.0.join("offsets.bin");
    let mut data = BufWriter::new(File::create(&data_path)?);
    let mut index = BufWriter::new(File::create(&index_path)?);
    index.write_all(&0u64.to_le_bytes())?;
    let mut bytes = 0u64;
    let mut stats = PreparationStats::default();
    let source = ffi::MatchOptions {
        profile: Profile::Foot as u8,
        reverse: false,
        max_match_distance_meters: 100.0,
        ..Default::default()
    };
    let destination = ffi::MatchOptions {
        reverse: true,
        ..source.clone()
    };
    for (i, (stop, hint)) in tt.coordinates.iter().zip(metadata).enumerate() {
        let mut coordinate = ffi::Coordinate::outdoor(f64::from(stop.lat), f64::from(stop.lon));
        let id = tt
            .location_id
            .get(i)
            .and_then(|s| tt.string(*s))
            .unwrap_or("");
        let name = tt
            .location_name
            .get(i)
            .and_then(|s| tt.string(*s))
            .unwrap_or("");
        let platform = router.match_platform(
            &coordinate,
            id,
            name,
            &hint.platform_code,
            &hint.route_names.join("\u{1f}"),
            25.0,
        )?;
        if platform.found {
            coordinate = ffi::Coordinate::indoor(coordinate.lat, coordinate.lon, platform.level);
            stats.platform_matched_stops += 1;
        }
        let raw = router.get_raw_match(&coordinate, 250.0)?;
        let record = StopMatch {
            origin: router.lookup_match(&coordinate, &source, &raw, &[])?,
            destination: router.lookup_match(&coordinate, &destination, &raw, &[])?,
            coordinate,
        };
        let size = record.heap_bytes();
        ensure!(
            size <= max_record_bytes,
            "stop {i} endpoint preparation needs {size} bytes; increase --matching-memory-mib"
        );
        stats.largest_decoded_record_bytes = stats.largest_decoded_record_bytes.max(size);
        stats.unmatched_origins += usize::from(record.origin.nodes.is_empty());
        stats.unmatched_destinations += usize::from(record.destination.nodes.is_empty());
        bytes = bytes
            .checked_add(record.write(&mut data)?)
            .context("endpoint scratch size overflow")?;
        index.write_all(&bytes.to_le_bytes())?;
        stats.stops += 1;
        if i % 10_000 == 0 {
            eprintln!(
                "Gentian endpoint preparation: {i}/{} locations",
                tt.coordinates.len()
            );
        }
    }
    data.flush()?;
    index.flush()?;
    drop(data);
    drop(index);
    let data_file = File::open(data_path)?;
    let index_file = File::open(index_path)?;
    let data = if bytes == 0 {
        None
    } else {
        Some(unsafe { MmapOptions::new().map(&data_file)? })
    };
    let offsets = unsafe { MmapOptions::new().map(&index_file)? };
    stats.scratch_bytes = bytes + offsets.len() as u64;
    Ok(MatchStore {
        data,
        offsets,
        _scratch: scratch,
        stats,
        max_record_bytes,
    })
}

/// Concatenate one destination bucket per requested stop without copying the
/// country's match table through FFI on each query.
pub fn append_bucket(out: &mut ffi::RawMatchResult, bucket: &ffi::RawMatchResult) -> Result<()> {
    ensure!(
        bucket.has_valid_shape() && bucket.level_codes.len() == 1,
        "invalid prepared destination bucket"
    );
    if out.offsets.is_empty() {
        out.offsets.push(0);
    }
    out.level_codes.extend_from_slice(&bucket.level_codes);
    out.distance_to_way
        .extend_from_slice(&bucket.distance_to_way);
    out.way_indices.extend_from_slice(&bucket.way_indices);
    out.nodes.extend_from_slice(&bucket.nodes);
    out.offsets.push(u32::try_from(out.nodes.len())?);
    Ok(())
}

pub fn empty_matches() -> ffi::RawMatchResult {
    ffi::RawMatchResult {
        offsets: vec![0],
        level_codes: vec![],
        distance_to_way: vec![],
        way_indices: vec![],
        nodes: vec![],
    }
}

pub fn sha256_file(path: &Path) -> Result<String> {
    sha256_open_file(&File::open(path)?)
}

fn sha256_open_file(file: &File) -> Result<String> {
    let before = file.metadata()?;
    let mut file = file.try_clone()?;
    file.rewind()?;
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 65536];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    let after = file.metadata()?;
    ensure!(
        metadata_stamp(&before) == metadata_stamp(&after),
        "snapshot file changed while hashing"
    );
    Ok(hex::encode(hash.finalize()))
}

pub fn verify_open_file_unchanged(file: &File, original: &fs::Metadata) -> Result<()> {
    ensure!(
        metadata_stamp(&file.metadata()?) == metadata_stamp(original),
        "verified Avens snapshot was modified in place during compilation"
    );
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct FileStamp {
    len: u64,
    modified: Option<std::time::SystemTime>,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

fn metadata_stamp(metadata: &fs::Metadata) -> FileStamp {
    FileStamp {
        len: metadata.len(),
        modified: metadata.modified().ok(),
        #[cfg(unix)]
        identity: {
            use std::os::unix::fs::MetadataExt;
            (
                metadata.dev(),
                metadata.ino(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            )
        },
    }
}

/// Capture the complete source tree, including inode/change timestamps on Unix.
/// Unlike the published identity cache, this detects atomic replacements and
/// in-place changes while native preparation/search are running.
pub struct NativeSnapshotGuard {
    root: PathBuf,
    stamps: Vec<(PathBuf, FileStamp)>,
}

impl NativeSnapshotGuard {
    pub fn capture(root: &Path) -> Result<Self> {
        fn scan(root: &Path, result: &mut Vec<(PathBuf, FileStamp)>) -> Result<()> {
            let metadata = fs::symlink_metadata(root)?;
            ensure!(
                !metadata.file_type().is_symlink(),
                "native snapshot contains a symlink"
            );
            result.push((root.to_path_buf(), metadata_stamp(&metadata)));
            if metadata.is_dir() {
                let mut entries = fs::read_dir(root)?.collect::<std::io::Result<Vec<_>>>()?;
                entries.sort_by_key(|e| e.file_name());
                for entry in entries {
                    scan(&entry.path(), result)?;
                }
            }
            Ok(())
        }
        let mut stamps = Vec::new();
        scan(root, &mut stamps)?;
        Ok(Self {
            root: root.to_path_buf(),
            stamps,
        })
    }

    pub fn verify(&self) -> Result<()> {
        ensure!(
            Self::capture(&self.root)?.stamps == self.stamps,
            "native source snapshot changed during Gentian compilation; use an immutable generation directory"
        );
        Ok(())
    }
}

#[derive(Deserialize)]
struct FileIdentity {
    path: Option<String>,
    bytes: u64,
    sha256: String,
}
#[derive(Deserialize)]
struct PairingManifest {
    schema_version: Option<u32>,
    format_version: Option<u32>,
    routing: FileIdentity,
    native_files: Vec<FileIdentity>,
}

/// Avens native IDs can only be used with the exact exported native snapshot.
/// Accept the experiment manifest and the existing completed Germany manifest.
pub fn verify_avens_snapshot(native: &Path, graph: &Path, manifest: &Path) -> Result<String> {
    verify_avens_snapshot_file(native, &File::open(graph)?, manifest)
}

/// Hash the exact open file handle that will later be mapped for routing.
pub fn verify_avens_snapshot_file(native: &Path, graph: &File, manifest: &Path) -> Result<String> {
    ensure!(
        fs::metadata(manifest)?.len() <= 16 * 1024 * 1024,
        "oversized routing manifest"
    );
    let binding: PairingManifest = serde_json::from_reader(File::open(manifest)?)?;
    ensure!(
        binding.schema_version == Some(1) || binding.format_version == Some(1),
        "unsupported Avens/native pairing manifest"
    );
    ensure!(
        graph.metadata()?.len() == binding.routing.bytes,
        "Avens graph length differs from manifest"
    );
    let graph_hash = sha256_open_file(graph)?;
    ensure!(
        graph_hash == binding.routing.sha256,
        "Avens graph hash differs from manifest"
    );
    let mut paths = BTreeSet::new();
    for record in binding.native_files {
        let path = record
            .path
            .context("native manifest entry lacks relative path")?;
        ensure!(
            !path.is_empty()
                && Path::new(&path)
                    .components()
                    .all(|c| matches!(c, Component::Normal(_))),
            "native manifest path must be relative and contain no traversal"
        );
        ensure!(
            paths.insert(path.clone()),
            "duplicate native manifest file: {path}"
        );
        let full = native.join(&path);
        ensure!(
            !fs::symlink_metadata(&full)?.file_type().is_symlink(),
            "native manifest file is a symlink"
        );
        ensure!(
            fs::metadata(&full)?.len() == record.bytes && sha256_file(&full)? == record.sha256,
            "native file differs from Avens source snapshot: {path}"
        );
    }
    // These define the native IDs, geometry and routing policy used by matching.
    for required in [
        "routing.bin",
        "node_to_osm.bin",
        "way_osm_idx.bin",
        "way_polylines_data.bin",
        "way_polylines_index.bin",
        "rtree_meta.bin",
        "rtree_data.bin",
    ] {
        ensure!(
            paths.contains(required),
            "Avens pairing manifest omits required native file {required}"
        );
    }
    fn collect(root: &Path, dir: &Path, out: &mut BTreeSet<String>) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            ensure!(!kind.is_symlink(), "native dataset contains a symlink");
            if kind.is_dir() {
                collect(root, &entry.path(), out)?;
            } else if kind.is_file() {
                let relative = entry
                    .path()
                    .strip_prefix(root)?
                    .to_string_lossy()
                    .replace('\\', "/");
                // This independently verified content-identity cache is not OSR input.
                if relative != "graph-identity.json" {
                    out.insert(relative);
                }
            }
        }
        Ok(())
    }
    let mut actual = BTreeSet::new();
    collect(native, native, &mut actual)?;
    paths.remove("graph-identity.json");
    ensure!(
        actual == paths,
        "native dataset file set differs from Avens source snapshot"
    );
    Ok(graph_hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_guard_detects_replacement_even_with_a_stale_published_identity() {
        let root = Scratch(
            std::env::temp_dir().join(format!("gentian-native-guard-{}", uuid::Uuid::new_v4())),
        );
        fs::create_dir_all(&root.0).unwrap();
        fs::write(root.0.join("routing.bin"), b"first").unwrap();
        fs::write(
            root.0.join("graph-identity.json"),
            b"unchanged cached identity",
        )
        .unwrap();
        let guard = NativeSnapshotGuard::capture(&root.0).unwrap();
        guard.verify().unwrap();
        fs::write(root.0.join("next.bin"), b"other").unwrap();
        fs::rename(root.0.join("next.bin"), root.0.join("routing.bin")).unwrap();
        assert!(guard.verify().is_err());
        assert_eq!(
            fs::read(root.0.join("graph-identity.json")).unwrap(),
            b"unchanged cached identity"
        );
    }

    #[test]
    fn pairing_rejects_mixed_snapshots_missing_files_and_path_traversal() {
        let root =
            Scratch(std::env::temp_dir().join(format!("gentian-pairing-{}", uuid::Uuid::new_v4())));
        let native = root.0.join("osr");
        fs::create_dir_all(&native).unwrap();
        let graph = root.0.join("region.aster");
        fs::write(&graph, b"exported routing fixture").unwrap();
        let mut records = Vec::new();
        for name in [
            "routing.bin",
            "node_to_osm.bin",
            "way_osm_idx.bin",
            "way_polylines_data.bin",
            "way_polylines_index.bin",
            "rtree_meta.bin",
            "rtree_data.bin",
        ] {
            fs::write(native.join(name), name.as_bytes()).unwrap();
            records.push(serde_json::json!({"path":name, "bytes": name.len(),
                "sha256": sha256_file(&native.join(name)).unwrap()}));
        }
        let binding = serde_json::json!({ "schema_version": 1,
            "routing": { "bytes": fs::metadata(&graph).unwrap().len(), "sha256": sha256_file(&graph).unwrap() },
            "native_files": records });
        let manifest = root.0.join("manifest.json");
        fs::write(&manifest, serde_json::to_vec(&binding).unwrap()).unwrap();
        assert!(verify_avens_snapshot(&native, &graph, &manifest).is_ok());
        fs::write(native.join("routing.bin"), b"routing.BAD").unwrap();
        assert!(verify_avens_snapshot(&native, &graph, &manifest).is_err());
        fs::write(native.join("routing.bin"), b"routing.bin").unwrap();
        fs::write(native.join("unexpected.bin"), b"new snapshot column").unwrap();
        assert!(verify_avens_snapshot(&native, &graph, &manifest).is_err());
        fs::remove_file(native.join("unexpected.bin")).unwrap();
        let mut omitted = binding.clone();
        omitted["native_files"].as_array_mut().unwrap().remove(0);
        fs::write(&manifest, serde_json::to_vec(&omitted).unwrap()).unwrap();
        assert!(verify_avens_snapshot(&native, &graph, &manifest).is_err());
        let mut traversal = binding.clone();
        traversal["native_files"][0]["path"] = "../region.aster".into();
        fs::write(&manifest, serde_json::to_vec(&traversal).unwrap()).unwrap();
        assert!(verify_avens_snapshot(&native, &graph, &manifest).is_err());
        fs::write(&manifest, serde_json::to_vec(&binding).unwrap()).unwrap();
        fs::write(&graph, b"different routing graph").unwrap();
        assert!(verify_avens_snapshot(&native, &graph, &manifest).is_err());
    }

    #[test]
    fn disk_bucket_preserves_levels_roles_costs_and_rejects_truncation() {
        let node = ffi::MatchedNode {
            node_index: 9,
            distance_to_node: 12.25,
            cost: 17,
        };
        let raw = ffi::RawMatchResult {
            offsets: vec![0, 1],
            level_codes: vec![37],
            distance_to_way: vec![0.125],
            way_indices: vec![7],
            nodes: vec![ffi::MatchedNodes {
                left: node,
                right: ffi::MatchedNode {
                    node_index: u32::MAX,
                    distance_to_node: 3.0,
                    cost: u32::MAX,
                },
            }],
        };
        let source = StopMatch {
            coordinate: ffi::Coordinate::indoor(52.0, 13.0, 1.0),
            origin: raw.clone(),
            destination: raw,
        };
        let mut bytes = Vec::new();
        assert_eq!(source.write(&mut bytes).unwrap(), bytes.len() as u64);
        let roundtrip = StopMatch::read(&bytes).unwrap();
        assert_eq!(roundtrip.origin.level_codes, vec![37]);
        assert_eq!(roundtrip.origin.nodes[0].left.cost, 17);
        assert_eq!(roundtrip.destination.nodes[0].right.node_index, u32::MAX);
        assert_eq!(roundtrip.coordinate.level, 1.0);
        assert!(roundtrip.coordinate.has_level);
        assert!(StopMatch::read(&bytes[..bytes.len() - 1]).is_err());
        let mut joined = empty_matches();
        append_bucket(&mut joined, &roundtrip.origin).unwrap();
        append_bucket(&mut joined, &roundtrip.destination).unwrap();
        assert_eq!(joined.offsets, vec![0, 1, 2]);
        assert_eq!(joined.level_codes, vec![37, 37]);
        assert!(joined.has_valid_shape());
    }
}
