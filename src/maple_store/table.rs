//! Sorted immutable keyed record file. Row boundaries and posting lists are
//! Elias–Fano encoded. File-backed mappings never decompress the entire table.
use super::elias_fano::{self, EliasFano};
use memmap2::{Mmap, MmapOptions};
use std::{
    collections::VecDeque,
    fs::File,
    io::{self, BufWriter, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
};
const MAGIC: &[u8; 8] = b"MAPLET01";
const HEADER: usize = 16;
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Maple table")
}

pub struct Writer {
    out: BufWriter<File>,
    offsets: Vec<u64>,
    last_key: Option<Vec<u8>>,
    end: u64,
}
impl Writer {
    pub fn new(path: &Path) -> io::Result<Self> {
        let mut out = BufWriter::new(File::create_new(path)?);
        out.write_all(MAGIC)?;
        out.write_all(&0u64.to_le_bytes())?;
        Ok(Self {
            out,
            offsets: vec![0],
            last_key: None,
            end: 0,
        })
    }
    pub fn push(&mut self, key: &str, payload: &[u8]) -> io::Result<u64> {
        if self
            .last_key
            .as_deref()
            .is_some_and(|last| last >= key.as_bytes())
        {
            return Err(bad());
        }
        let key_len = u32::try_from(key.len()).map_err(|_| bad())?;
        self.out.write_all(&key_len.to_le_bytes())?;
        self.out.write_all(key.as_bytes())?;
        self.out.write_all(payload)?;
        self.end = self
            .end
            .checked_add(4)
            .and_then(|x| x.checked_add(key.len() as u64))
            .and_then(|x| x.checked_add(payload.len() as u64))
            .ok_or_else(bad)?;
        self.last_key = Some(key.as_bytes().to_vec());
        let ordinal = self.offsets.len() as u64 - 1;
        self.offsets.push(self.end);
        Ok(ordinal)
    }
    pub fn finish(mut self) -> io::Result<()> {
        let index = elias_fano::encode(&self.offsets)?;
        self.out.write_all(&index)?;
        self.out.seek(SeekFrom::Start(8))?;
        self.out.write_all(&self.end.to_le_bytes())?;
        self.out.flush()?;
        self.out.get_ref().sync_all()
    }
}
pub struct Table {
    map: Mmap,
    data_end: usize,
    count: usize,
}
impl Table {
    fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        // SAFETY: published files are created in staging, then renamed into an
        // immutable generation directory. Never overwrite or truncate them.
        // Unlinking a retired inode is safe while mappings remain open.
        let map = unsafe { MmapOptions::new().map(&file)? };
        if map.get(..8) != Some(MAGIC.as_slice()) {
            return Err(bad());
        }
        let bytes = map.get(8..16).ok_or_else(bad)?;
        let end = usize::try_from(u64::from_le_bytes(bytes.try_into().map_err(|_| bad())?))
            .map_err(|_| bad())?;
        let data_end = HEADER.checked_add(end).ok_or_else(bad)?;
        let ef = EliasFano::open(map.get(data_end..).ok_or_else(bad)?)?;
        if ef.is_empty() || ef.get(0)? != 0 || ef.get(ef.len() - 1)? != end as u64 {
            return Err(bad());
        }
        let count = ef.len() - 1;
        Ok(Self {
            map,
            data_end,
            count,
        })
    }
    pub fn len(&self) -> usize {
        self.count
    }
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
    pub fn record(&self, i: usize) -> io::Result<(&str, &[u8])> {
        if i >= self.count {
            return Err(bad());
        }
        let ef = EliasFano::open(&self.map[self.data_end..])?;
        let begin = HEADER
            .checked_add(usize::try_from(ef.get(i)?).map_err(|_| bad())?)
            .ok_or_else(bad)?;
        let end = HEADER
            .checked_add(usize::try_from(ef.get(i + 1)?).map_err(|_| bad())?)
            .ok_or_else(bad)?;
        let row = self
            .map
            .get(begin..end)
            .filter(|_| end <= self.data_end)
            .ok_or_else(bad)?;
        let key_len = u32::from_le_bytes(
            row.get(..4)
                .ok_or_else(bad)?
                .try_into()
                .map_err(|_| bad())?,
        ) as usize;
        let key_end = 4usize.checked_add(key_len).ok_or_else(bad)?;
        let key = std::str::from_utf8(row.get(4..key_end).ok_or_else(bad)?).map_err(|_| bad())?;
        Ok((key, row.get(key_end..).ok_or_else(bad)?))
    }
    pub fn get(&self, key: &str) -> io::Result<Option<&[u8]>> {
        let mut lo = 0;
        let mut hi = self.count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (found, data) = self.record(mid)?;
            match found.cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Some(data)),
            }
        }
        Ok(None)
    }
}

/// Weak, bounded mapping cache: overlapping requests share one mapping, but
/// idle services never pin retired inodes. Linux retains reusable page-cache
/// pages independently of these mappings.
type Cache = VecDeque<(PathBuf, Weak<Table>)>;
static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
pub fn mapped(path: &Path) -> io::Result<Arc<Table>> {
    let cache = CACHE.get_or_init(|| Mutex::new(VecDeque::new()));
    let mut cache = cache.lock().map_err(|_| bad())?;
    if let Some(i) = cache.iter().position(|(p, _)| p == path) {
        let entry = cache.remove(i).ok_or_else(bad)?;
        if let Some(table) = entry.1.upgrade() {
            cache.push_back(entry);
            return Ok(table);
        }
    }
    let table = Arc::new(Table::open(path)?);
    cache.push_back((path.to_owned(), Arc::downgrade(&table)));
    if cache.len() > 128 {
        cache.pop_front();
    }
    Ok(table)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mapped_lookup_and_unlink() {
        let path = std::env::temp_dir().join(format!("maple-{}", uuid::Uuid::new_v4()));
        let mut w = Writer::new(&path).unwrap();
        assert_eq!(w.push("a", b"one").unwrap(), 0);
        assert_eq!(w.push("z", b"two").unwrap(), 1);
        w.finish().unwrap();
        let t = Table::open(&path).unwrap();
        assert_eq!(t.get("a").unwrap(), Some(b"one".as_slice()));
        assert_eq!(t.get("missing").unwrap(), None);
        assert_eq!(t.record(1).unwrap(), ("z", b"two".as_slice()));
        #[cfg(unix)]
        {
            std::fs::remove_file(&path).unwrap();
            assert_eq!(t.get("z").unwrap(), Some(b"two".as_slice()));
        }
        #[cfg(not(unix))]
        {
            drop(t);
            std::fs::remove_file(&path).unwrap();
        }
    }
}
