//! Gentian-published exact-speed, finite-window FILTRA mask.
//! The mask is never applied to a different timetable, speed, or interval.
use super::filtra::{self, FiltraOptions, FiltraResult};
use super::timetable::ZeroCopyTimetable;
use super::timetable_mmap::MappedTimetable;
use anyhow::{Context, Result, ensure};
use std::{fs, io::Write, path::{Path, PathBuf}, time::Instant};

const MAGIC: &[u8;8]=b"FILTR001";
const HEADER: usize=8+4+8*6+32;
const CHECKSUM: usize=32;
const DAY:i64=86_400;

pub(crate) struct Persisted {
    pub result: FiltraResult,
    pub build_ms: f64,
    pub bytes: usize,
    pub speed_from: u32,
    pub speed_to: u32,
}

pub(crate) fn clamp_window(tt:&ZeroCopyTimetable<'_>, from:i64,to:i64)->Option<(i64,i64)> {
    let start=i64::from(tt.header().first_utc_day)*DAY;
    let end=start+i64::from(tt.header().day_count)*DAY;
    let (from,to)=(from.max(start),to.min(end));
    (from<to).then_some((from,to))
}

fn validate(speed:u32,from:i64,to:i64)->Result<()> {
    ensure!((500..=2000).contains(&speed),"FILTRA speed must be 500..=2000 mm/s");
    ensure!(to.checked_sub(from).is_some_and(|d| d>0 && d<=14*DAY),"FILTRA window must be 1 second to 14 days");
    Ok(())
}

fn path_for(path:&Path,speed:u32,from:i64,to:i64)->PathBuf {
    path.with_extension(format!("filtra-v1-{speed}-{from}-{to}.bin"))
}

/// Filenames are discovery hints only. Loading verifies the full graph
/// fingerprint, speed, window, edge count and checksum.
fn parse_name(stem: &str, name: &str) -> Option<(u32,i64,i64)> {
    let suffix = name.strip_prefix(stem)?.strip_prefix(".filtra-v1-")?.strip_suffix(".bin")?;
    let mut parts = suffix.split('-');
    let speed = parts.next()?.parse().ok()?;
    let from = parts.next()?.parse().ok()?;
    let to = parts.next()?.parse().ok()?;
    if parts.next().is_some() || validate(speed,from,to).is_err() { return None; }
    Some((speed,from,to))
}
pub(crate) fn discover(path: &Path, tt: &ZeroCopyTimetable<'_>, now: i64) -> Result<Vec<(u32,i64,i64)>> {
    let stem = path.file_stem().and_then(|s|s.to_str()).context("invalid timetable filename")?;
    let parent = path.parent().filter(|p|!p.as_os_str().is_empty()).unwrap_or_else(||Path::new("."));
    let mut candidates = Vec::new();
    for entry in fs::read_dir(parent)? {
        let Ok(entry) = entry else { continue; };
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue; };
        let Some((speed,from,to)) = parse_name(stem,name) else { continue; };
        if clamp_window(tt,from,to) == Some((from,to)) {
            candidates.push((speed,from,to));
        }
    }
    // Prefer nominal/nearby speeds, then a current window. One window per speed.
    candidates.sort_unstable_by_key(|&(speed,from,to)| (
        speed.abs_diff(1200),speed,!(from <= now && now < to),
        from.abs_diff(now),std::cmp::Reverse(to)));
    candidates.dedup();
    Ok(candidates)
}

fn encode(result:&FiltraResult, fingerprint:[u8;32], speed:u32, from:i64,to:i64, build_us:u64)->Vec<u8> {
    let n=result.keep.len();
    let mut bytes=Vec::with_capacity(HEADER+n.div_ceil(8)+CHECKSUM);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&speed.to_le_bytes());
    bytes.extend_from_slice(&from.to_le_bytes());
    bytes.extend_from_slice(&to.to_le_bytes());
    for v in [n as u64,result.searches,result.trip_instances as u64,build_us] {
        bytes.extend_from_slice(&v.to_le_bytes());
    }
    bytes.extend_from_slice(&fingerprint);
    debug_assert_eq!(bytes.len(),HEADER);
    bytes.resize(HEADER+n.div_ceil(8),0);
    for (i,&keep) in result.keep.iter().enumerate() {
        if keep { bytes[HEADER+i/8]|=1<<(i%8); }
    }
    let digest=blake3::hash(&bytes);
    bytes.extend_from_slice(digest.as_bytes());
    bytes
}

fn decode(bytes:&[u8],fingerprint:[u8;32],speed:u32,from:i64,to:i64,n:usize)->Result<Persisted> {
    validate(speed,from,to)?;
    ensure!(bytes.len()==HEADER+n.div_ceil(8)+CHECKSUM,"FILTRA sidecar length mismatch");
    ensure!(&bytes[..8]==MAGIC,"FILTRA sidecar version mismatch");
    let end=bytes.len()-CHECKSUM;
    ensure!(blake3::hash(&bytes[..end]).as_bytes()==&bytes[end..],"FILTRA sidecar checksum mismatch");
    ensure!(u32::from_le_bytes(bytes[8..12].try_into()?)==speed,"FILTRA speed mismatch");
    let read=|at:usize| -> u64 {u64::from_le_bytes(bytes[at..at+8].try_into().expect("checked header length"))};
    ensure!(read(12) as i64==from && read(20) as i64==to,"FILTRA window mismatch");
    ensure!(read(28)==n as u64,"FILTRA edge count mismatch");
    ensure!(bytes[60..92]==fingerprint,"FILTRA timetable fingerprint mismatch");
    if n%8!=0 {
        ensure!(bytes[end-1]>>(n%8)==0,"FILTRA nonzero padding");
    }
    Ok(Persisted {
        result:FiltraResult {
            keep:(0..n).map(|i|bytes[HEADER+i/8]&(1<<(i%8))!=0).collect(),
            searches:read(36),
            trip_instances:usize::try_from(read(44))?,
        },
        build_ms:read(52) as f64/1000.0,
        bytes:bytes.len(),
        speed_from:speed, speed_to:speed,
    })
}

/// A certificate can cover an integer-speed interval when *all* rounded
/// raw walk costs are identical. Fixed transfer rules then give the same
/// effective costs and the entire two-round search is invariant.
/// No interpolation or monotonicity of the set of optimal edges is assumed.
fn equivalent_interval(raws: impl IntoIterator<Item=u32>, speed:u32)->(u32,u32) {
    let (mut lo,mut hi)=(500u64,2000u64);
    for raw in raws {
        let n=u64::from(raw)*1200;
        if n==0 {continue;}
        let q=n.div_ceil(u64::from(speed));
        lo=lo.max(n.div_ceil(q));
        if q>1 {hi=hi.min((n-1)/(q-1));}
        if lo==hi {break;}
    }
    debug_assert!(lo<=u64::from(speed) && u64::from(speed)<=hi);
    (lo as u32,hi as u32)
}

fn timetable_interval(tt:&ZeroCopyTimetable<'_>, speed:u32)->(u32,u32) {
    equivalent_interval(tt.footpaths_out().iter().map(|p|p.seconds()),speed)
}

/// Explicit compiler step. No database, OSR, or online router is involved.
pub fn build_for_timetable(path:&Path,speed:u32,from:i64,to:i64)->Result<PathBuf> {
    validate(speed,from,to)?;
    let mapped=MappedTimetable::open(path)?;
    let tt=mapped.view()?;
    let (from,to)=clamp_window(&tt,from,to).context("FILTRA window outside timetable")?;
    let fingerprint=mapped.content_fingerprint();
    let (speed,speed_to)=timetable_interval(&tt,speed);
    eprintln!("FILTRA exact-cost speed certificate: [{speed}, {speed_to}] mm/s");
    let dest=path_for(path,speed,from,to);
    // Reuse only a fully verified artifact; corrupt/stale files are rebuilt.
    if load(path,fingerprint,tt.footpaths_out().len(),speed,from,to).is_ok() {
        return Ok(dest);
    }
    let start=Instant::now();
    let result=filtra::compute_at_speed(tt,&FiltraOptions{
        from_unix:from,to_unix:to,horizon_seconds:0,egress_witness:false,
    },speed);
    let build_us=u64::try_from(start.elapsed().as_micros())?;
    let bytes=encode(&result,fingerprint,speed,from,to,build_us);
    let temp=dest.with_extension(format!("{}.building",uuid::Uuid::new_v4()));
    let published=(|| -> Result<()> {
        let mut file=fs::OpenOptions::new().create_new(true).write(true).open(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        // Validate what is about to be published, including the exact graph ID.
        decode(&fs::read(&temp)?,fingerprint,speed,from,to,result.keep.len())?;
        fs::rename(&temp,&dest)?;
        Ok(())
    })();
    if published.is_err() { let _=fs::remove_file(&temp); }
    published?;
    eprintln!("FILTRA sidecar: {} bytes, {} / {} edges, {} searches, {:.3}s compiler time",
        bytes.len(),result.kept(),result.keep.len(),result.searches,build_us as f64/1_000_000.0);
    Ok(dest)
}

pub(crate) fn load(path:&Path,fingerprint:[u8;32],n:usize,speed:u32,from:i64,to:i64)->Result<Persisted> {
    validate(speed,from,to)?;
    let path=path_for(path,speed,from,to);
    let expected=HEADER+n.div_ceil(8)+CHECKSUM;
    ensure!(fs::metadata(&path).with_context(||format!("opening {}",path.display()))?.len()==expected as u64,
        "FILTRA sidecar length mismatch");
    decode(&fs::read(&path)?,fingerprint,speed,from,to,n)
}

/// Validate the requested speed against the pinned graph before reusing a
/// canonical exact-speed artifact. Old exact-key artifacts remain readable.
pub(crate) fn load_for_timetable(path:&Path,tt:&ZeroCopyTimetable<'_>,fingerprint:[u8;32],speed:u32,from:i64,to:i64)->Result<Persisted> {
    validate(speed,from,to)?;
    let (lo,hi)=timetable_interval(tt,speed);
    let mut p=load(path,fingerprint,tt.footpaths_out().len(),lo,from,to)
        .or_else(|_|load(path,fingerprint,tt.footpaths_out().len(),speed,from,to))?;
    p.speed_from=lo;
    p.speed_to=hi;
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn discover_only_matching_final_sidecar_names() {
        assert_eq!(parse_name("swiss","swiss.filtra-v1-730-100-200.bin"),Some((730,100,200)));
        for invalid in ["other.filtra-v1-730-100-200.bin",
            "swiss.filtra-v1-730-100-200.bin.building",
            "swiss.filtra-v1-2001-100-200.bin",
            "swiss.filtra-v1-730-200-100.bin",
            "swiss.filtra-v1-730-100-200-300.bin"] {
            assert_eq!(parse_name("swiss",invalid),None);
        }
    }
    #[test]
    fn exact_cost_interval_covers_only_equal_rounded_costs() {
        use crate::routing_common::pruning_experiment::walk_seconds_at;
        for raw in [0,1,2,17,101,600,65535] {
            for speed in [500,501,800,1200,1201,1800,2000] {
                let (lo,hi)=equivalent_interval([raw],speed);
                for s in 500..=2000 {
                    assert_eq!((lo..=hi).contains(&s),walk_seconds_at(raw,s)==walk_seconds_at(raw,speed));
                }
            }
        }
        let (lo,hi)=equivalent_interval([1,2,17,101],1200);
        for s in lo..=hi {
            assert!([1,2,17,101].iter().all(|&r|walk_seconds_at(r,s)==walk_seconds_at(r,1200)));
        }
    }
    #[test]
    fn filtra_sidecar_rejects_wrong_identity_and_corruption() {
        let result=FiltraResult{keep:vec![true,false,true,false,false,false,false,true,true],searches:21,trip_instances:8};
        let id=[7;32];
        let bytes=encode(&result,id,1200,10,100,5432);
        let parsed=decode(&bytes,id,1200,10,100,9).unwrap();
        assert_eq!(parsed.result.keep,result.keep);
        assert_eq!(parsed.result.searches,21);
        assert_eq!(parsed.result.trip_instances,8);
        assert!(decode(&bytes,[8;32],1200,10,100,9).is_err());
        assert!(decode(&bytes,id,1201,10,100,9).is_err());
        assert!(decode(&bytes,id,1200,11,100,9).is_err());
        assert!(decode(&bytes,id,1200,10,100,8).is_err());
        let mut corrupt=bytes.clone(); corrupt[HEADER]^=1;
        assert!(decode(&corrupt,id,1200,10,100,9).is_err());
        assert!(decode(&bytes[..bytes.len()-1],id,1200,10,100,9).is_err());
    }
}
