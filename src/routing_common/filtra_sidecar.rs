//! Gentian-published static FILTRA certificates for inclusive speed intervals.
//! V2 artifacts bind the timetable fingerprint, speed range, and UTC window.
use super::filtra::{self, FiltraOptions, FiltraResult};
use super::timetable::ZeroCopyTimetable;
use super::timetable_mmap::MappedTimetable;
use anyhow::{Context, Result, ensure};
use std::{fs, io::Write, path::{Path, PathBuf}, time::Instant};

const MAGIC: &[u8;8]=b"FILTR002";
const HEADER: usize=8+4+4+8*6+32;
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
fn validate(lo:u32,hi:u32,from:i64,to:i64)->Result<()> {
    ensure!(300<=lo && lo<=hi && hi<=10_000,"FILTRA speed interval must lie in 300..=10000 mm/s");
    ensure!(to.checked_sub(from).is_some_and(|d|d>0 && d<=14*DAY),"FILTRA window must be 1 second to 14 days");
    Ok(())
}
fn path_for(path:&Path,lo:u32,hi:u32,from:i64,to:i64)->PathBuf {
    path.with_extension(format!("filtra-v2-{lo}-{hi}-{from}-{to}.bin"))
}
fn parse_name(stem:&str,name:&str)->Option<(u32,u32,i64,i64)> {
    let suffix=name.strip_prefix(stem)?.strip_prefix(".filtra-v2-")?.strip_suffix(".bin")?;
    let mut parts=suffix.split('-');
    let lo=parts.next()?.parse().ok()?;
    let hi=parts.next()?.parse().ok()?;
    let from=parts.next()?.parse().ok()?;
    let to=parts.next()?.parse().ok()?;
    if parts.next().is_some() || validate(lo,hi,from,to).is_err(){return None;}
    Some((lo,hi,from,to))
}
pub(crate) fn discover(path:&Path,tt:&ZeroCopyTimetable<'_>,now:i64)->Result<Vec<(u32,u32,i64,i64)>> {
    let stem=path.file_stem().and_then(|s|s.to_str()).context("invalid timetable filename")?;
    let parent=path.parent().filter(|p|!p.as_os_str().is_empty()).unwrap_or_else(||Path::new("."));
    let mut candidates=Vec::new();
    for entry in fs::read_dir(parent)? {
        let Ok(entry)=entry else {continue;};
        let name=entry.file_name();
        let Some(name)=name.to_str() else {continue;};
        let Some((lo,hi,from,to))=parse_name(stem,name) else {continue;};
        if clamp_window(tt,from,to)==Some((from,to)){candidates.push((lo,hi,from,to));}
    }
    // Current windows first, then ranges covering (or nearest) nominal walking
    // speed. Prefer wider coverage among equally close ranges.
    candidates.sort_unstable_by_key(|&(lo,hi,from,to)|(
        !(from<=now && now<to),1200u32.clamp(lo,hi).abs_diff(1200),
        std::cmp::Reverse(hi-lo),from.abs_diff(now),std::cmp::Reverse(to)));
    candidates.dedup();
    Ok(candidates)
}
fn encode(result:&FiltraResult,fingerprint:[u8;32],lo:u32,hi:u32,from:i64,to:i64,build_us:u64)->Vec<u8> {
    let n=result.keep.len();
    let mut bytes=Vec::with_capacity(HEADER+n.div_ceil(8)+CHECKSUM);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&lo.to_le_bytes());
    bytes.extend_from_slice(&hi.to_le_bytes());
    bytes.extend_from_slice(&from.to_le_bytes());
    bytes.extend_from_slice(&to.to_le_bytes());
    for v in [n as u64,result.searches,result.trip_instances as u64,build_us]{bytes.extend_from_slice(&v.to_le_bytes());}
    bytes.extend_from_slice(&fingerprint);
    debug_assert_eq!(bytes.len(),HEADER);
    bytes.resize(HEADER+n.div_ceil(8),0);
    for (i,&keep) in result.keep.iter().enumerate(){if keep{bytes[HEADER+i/8]|=1<<(i%8);}}
    let digest=blake3::hash(&bytes);
    bytes.extend_from_slice(digest.as_bytes());
    bytes
}
fn decode(bytes:&[u8],fingerprint:[u8;32],lo:u32,hi:u32,from:i64,to:i64,n:usize)->Result<Persisted> {
    validate(lo,hi,from,to)?;
    ensure!(bytes.len()==HEADER+n.div_ceil(8)+CHECKSUM,"FILTRA sidecar length mismatch");
    ensure!(&bytes[..8]==MAGIC,"FILTRA sidecar version mismatch");
    let end=bytes.len()-CHECKSUM;
    ensure!(blake3::hash(&bytes[..end]).as_bytes()==&bytes[end..],"FILTRA checksum mismatch");
    ensure!(u32::from_le_bytes(bytes[8..12].try_into()?)==lo && u32::from_le_bytes(bytes[12..16].try_into()?)==hi,"FILTRA speed range mismatch");
    let read=|at:usize|u64::from_le_bytes(bytes[at..at+8].try_into().expect("checked header length"));
    ensure!(read(16) as i64==from && read(24) as i64==to,"FILTRA window mismatch");
    ensure!(read(32)==n as u64,"FILTRA edge count mismatch");
    ensure!(bytes[64..96]==fingerprint,"FILTRA timetable fingerprint mismatch");
    if n%8!=0 {ensure!(bytes[end-1]>>(n%8)==0,"FILTRA nonzero padding");}
    Ok(Persisted{
        result:FiltraResult{keep:(0..n).map(|i|bytes[HEADER+i/8]&(1<<(i%8))!=0).collect(),
            searches:read(40),trip_instances:usize::try_from(read(48))?},
        build_ms:read(56) as f64/1000.0,bytes:bytes.len(),speed_from:lo,speed_to:hi
    })
}
pub fn build_for_timetable(path:&Path,speed:u32,from:i64,to:i64)->Result<PathBuf> {
    build_for_interval(path,speed,speed,from,to)
}
pub fn build_for_interval(path:&Path,lo:u32,hi:u32,from:i64,to:i64)->Result<PathBuf> {
    validate(lo,hi,from,to)?;
    let mapped=MappedTimetable::open(path)?;
    let tt=mapped.view()?;
    let (from,to)=clamp_window(&tt,from,to).context("FILTRA window outside timetable")?;
    let fingerprint=mapped.content_fingerprint();
    let dest=path_for(path,lo,hi,from,to);
    if load_for_timetable(path,&tt,fingerprint,lo,hi,from,to).is_ok(){return Ok(dest);}
    eprintln!("FILTRA speed certificate: [{lo}, {hi}] mm/s");
    let start=Instant::now();
    let result=filtra::compute_interval(tt,&FiltraOptions{from_unix:from,to_unix:to,horizon_seconds:0,egress_witness:false},lo,hi);
    let build_us=u64::try_from(start.elapsed().as_micros())?;
    let bytes=encode(&result,fingerprint,lo,hi,from,to,build_us);
    let temp=dest.with_extension(format!("{}.building",uuid::Uuid::new_v4()));
    let published=(||->Result<()>{
        let mut file=fs::OpenOptions::new().create_new(true).write(true).open(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        decode(&fs::read(&temp)?,fingerprint,lo,hi,from,to,result.keep.len())?;
        fs::rename(&temp,&dest)?;
        Ok(())
    })();
    if published.is_err(){let _=fs::remove_file(&temp);}
    published?;
    eprintln!("FILTRA sidecar: {} bytes, {} / {} edges, {} searches, {:.3}s compiler time",
        bytes.len(),result.kept(),result.keep.len(),result.searches,build_us as f64/1_000_000.0);
    Ok(dest)
}
pub(crate) fn load_for_timetable(path:&Path,tt:&ZeroCopyTimetable<'_>,fingerprint:[u8;32],lo:u32,hi:u32,from:i64,to:i64)->Result<Persisted> {
    validate(lo,hi,from,to)?;
    ensure!(clamp_window(tt,from,to)==Some((from,to)),"FILTRA window outside timetable");
    let n=tt.footpaths_out().len();
    let path=path_for(path,lo,hi,from,to);
    let expected=HEADER+n.div_ceil(8)+CHECKSUM;
    ensure!(fs::metadata(&path).with_context(||format!("opening {}",path.display()))?.len()==expected as u64,
        "FILTRA sidecar length mismatch");
    decode(&fs::read(&path)?,fingerprint,lo,hi,from,to,n)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn discover_only_final_v2_intervals(){
        assert_eq!(parse_name("swiss","swiss.filtra-v2-1000-1400-100-200.bin"),Some((1000,1400,100,200)));
        for invalid in ["swiss.filtra-v1-1200-100-200.bin","other.filtra-v2-1000-1400-100-200.bin",
            "swiss.filtra-v2-1000-1400-100-200.bin.building","swiss.filtra-v2-1400-1000-100-200.bin",
            "swiss.filtra-v2-200-1400-100-200.bin","swiss.filtra-v2-1000-1400-200-100.bin"] {
            assert_eq!(parse_name("swiss",invalid),None);
        }
    }
    #[test]
    fn interval_identity_and_corruption(){
        let result=FiltraResult{keep:vec![true,false,true,false,false,false,false,true,true],searches:21,trip_instances:8};
        let id=[7;32];
        let bytes=encode(&result,id,1000,1400,10,100,5432);
        let parsed=decode(&bytes,id,1000,1400,10,100,9).unwrap();
        assert_eq!(parsed.result.keep,result.keep);
        assert_eq!((parsed.speed_from,parsed.speed_to),(1000,1400));
        assert_eq!(parsed.result.searches,21);
        assert!(decode(&bytes,[8;32],1000,1400,10,100,9).is_err());
        assert!(decode(&bytes,id,1001,1400,10,100,9).is_err());
        assert!(decode(&bytes,id,1000,1401,10,100,9).is_err());
        assert!(decode(&bytes,id,1000,1400,11,100,9).is_err());
        assert!(decode(&bytes,id,1000,1400,10,100,8).is_err());
        let mut corrupt=bytes.clone();corrupt[HEADER]^=1;
        assert!(decode(&corrupt,id,1000,1400,10,100,9).is_err());
        assert!(decode(&bytes[..bytes.len()-1],id,1000,1400,10,100,9).is_err());
    }
}
