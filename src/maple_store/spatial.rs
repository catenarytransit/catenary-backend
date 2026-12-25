//! Packed, read-only STR R-tree. Leaves point to shape table ordinals.
//! No geometry is duplicated and queries traverse shared file-backed pages.
use memmap2::{Mmap, MmapOptions};
use std::{
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

const MAGIC: &[u8; 8] = b"MAPLERT1";
const HEADER: usize = 24;
const STRIDE: usize = 48;
const FANOUT: usize = 32;

fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Maple shape R-tree")
}

/// Longitude/latitude envelope in the same coordinate system as stored shapes.
/// A dateline-crossing query is represented by two non-crossing envelopes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bounds {
    pub min_x: f64,
    pub min_y: f64,
    pub max_x: f64,
    pub max_y: f64,
}
impl Bounds {
    pub fn new(min_x: f64, min_y: f64, max_x: f64, max_y: f64) -> io::Result<Self> {
        let b = Self {
            min_x,
            min_y,
            max_x,
            max_y,
        };
        if [min_x, min_y, max_x, max_y].iter().all(|x| x.is_finite())
            && min_x <= max_x
            && min_y <= max_y
        {
            Ok(b)
        } else {
            Err(bad())
        }
    }
    fn union(self, b: Self) -> Self {
        Self {
            min_x: self.min_x.min(b.min_x),
            min_y: self.min_y.min(b.min_y),
            max_x: self.max_x.max(b.max_x),
            max_y: self.max_y.max(b.max_y),
        }
    }
    fn intersects(self, b: Self) -> bool {
        self.min_x <= b.max_x
            && b.min_x <= self.max_x
            && self.min_y <= b.max_y
            && b.min_y <= self.max_y
    }
}
#[derive(Clone, Copy)]
struct Node {
    bounds: Bounds,
    first: u64,
    children: u64,
}

/// Bulk-load with sort-tile-recursive grouping. One entry per nonempty shape;
/// only bounding boxes (not decoded geometry) are held in the import worker.
pub(super) fn write(path: &Path, entries: Vec<(Bounds, u64)>) -> io::Result<()> {
    let mut level: Vec<Node> = entries
        .into_iter()
        .map(|(bounds, first)| Node {
            bounds,
            first,
            children: 0,
        })
        .collect();
    let mut nodes = Vec::new();
    let center_x = |n: &Node| n.bounds.min_x * 0.5 + n.bounds.max_x * 0.5;
    let center_y = |n: &Node| n.bounds.min_y * 0.5 + n.bounds.max_y * 0.5;
    while level.len() > 1 {
        level.sort_unstable_by(|a, b| center_x(a).total_cmp(&center_x(b)));
        let groups = level.len().div_ceil(FANOUT);
        let slices = groups.isqrt() + usize::from(groups.isqrt().pow(2) < groups);
        let slice_size = groups.div_ceil(slices) * FANOUT;
        for slice in level.chunks_mut(slice_size) {
            slice.sort_unstable_by(|a, b| center_y(a).total_cmp(&center_y(b)));
        }
        let mut parents = Vec::with_capacity(groups);
        for group in level.chunks(FANOUT) {
            let bounds = group
                .iter()
                .skip(1)
                .fold(group[0].bounds, |b, n| b.union(n.bounds));
            parents.push(Node {
                bounds,
                first: nodes.len() as u64,
                children: group.len() as u64,
            });
            nodes.extend_from_slice(group);
        }
        level = parents;
    }
    nodes.extend(level);
    let mut out = BufWriter::new(File::create_new(path)?);
    out.write_all(MAGIC)?;
    out.write_all(&(nodes.len() as u64).to_le_bytes())?;
    out.write_all(&(nodes.len().checked_sub(1).map_or(u64::MAX, |i| i as u64)).to_le_bytes())?;
    for n in nodes {
        for v in [
            n.bounds.min_x,
            n.bounds.min_y,
            n.bounds.max_x,
            n.bounds.max_y,
        ] {
            out.write_all(&v.to_le_bytes())?;
        }
        out.write_all(&n.first.to_le_bytes())?;
        out.write_all(&n.children.to_le_bytes())?;
    }
    out.flush()?;
    out.get_ref().sync_all()
}

pub(super) struct Tree {
    map: Mmap,
    count: usize,
}
impl Tree {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        // SAFETY: generation files are never overwritten or truncated.
        let map = unsafe { MmapOptions::new().map(&file)? };
        if map.get(..8) != Some(MAGIC.as_slice()) {
            return Err(bad());
        }
        let count = usize::try_from(read_u64(&map, 8)?).map_err(|_| bad())?;
        if HEADER
            .checked_add(count.checked_mul(STRIDE).ok_or_else(bad)?)
            .ok_or_else(bad)?
            != map.len()
            || read_u64(&map, 16)? != count.checked_sub(1).map_or(u64::MAX, |i| i as u64)
        {
            return Err(bad());
        }
        Ok(Self { map, count })
    }
    fn node(&self, i: usize) -> io::Result<Node> {
        if i >= self.count {
            return Err(bad());
        }
        let row = &self.map[HEADER + i * STRIDE..HEADER + (i + 1) * STRIDE];
        let f = |at| read_u64(row, at).map(f64::from_bits);
        Ok(Node {
            bounds: Bounds::new(f(0)?, f(8)?, f(16)?, f(24)?)?,
            first: read_u64(row, 32)?,
            children: read_u64(row, 40)?,
        })
    }
    /// Emits bounding-box candidates, not exact geometry intersections.
    pub fn visit(&self, query: Bounds, mut f: impl FnMut(u64) -> io::Result<()>) -> io::Result<()> {
        Bounds::new(query.min_x, query.min_y, query.max_x, query.max_y)?;
        let Some(root) = self.count.checked_sub(1) else {
            return Ok(());
        };
        let mut stack = vec![root];
        while let Some(i) = stack.pop() {
            let n = self.node(i)?;
            if !n.bounds.intersects(query) {
                continue;
            }
            if n.children == 0 {
                f(n.first)?;
            } else {
                let first = usize::try_from(n.first).map_err(|_| bad())?;
                let count = usize::try_from(n.children).map_err(|_| bad())?;
                // Children always precede their parent; reject cycles and
                // oversized fanout in malformed replicated files.
                let end = first.checked_add(count).ok_or_else(bad)?;
                if count > FANOUT || end > i {
                    return Err(bad());
                }
                stack.extend((first..end).rev());
            }
        }
        Ok(())
    }
}
fn read_u64(bytes: &[u8], at: usize) -> io::Result<u64> {
    Ok(u64::from_le_bytes(
        bytes
            .get(at..at + 8)
            .ok_or_else(bad)?
            .try_into()
            .map_err(|_| bad())?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn packed_tree_matches_scan_and_survives_unlink() {
        let path = std::env::temp_dir().join(format!("maple-tree-{}", uuid::Uuid::new_v4()));
        let entries: Vec<_> = (0..4097)
            .map(|i| {
                let x = ((i * 79) % 103) as f64;
                let y = ((i * 13) % 113) as f64;
                (Bounds::new(x, y, x + 2.0, y + 1.0).unwrap(), i)
            })
            .collect();
        write(&path, entries.clone()).unwrap();
        let tree = Tree::open(&path).unwrap();
        for x in [0.0, 17.0, 60.0, 110.0] {
            let q = Bounds::new(x, 10.0, x + 15.0, 56.0).unwrap();
            let mut actual = Vec::new();
            tree.visit(q, |i| {
                actual.push(i);
                Ok(())
            })
            .unwrap();
            actual.sort_unstable();
            let expected: Vec<_> = entries
                .iter()
                .filter(|(b, _)| b.intersects(q))
                .map(|(_, i)| *i)
                .collect();
            assert_eq!(expected, actual);
        }
        #[cfg(unix)]
        {
            std::fs::remove_file(&path).unwrap();
            let mut n = 0;
            tree.visit(Bounds::new(-1., -1., 200., 200.).unwrap(), |_| {
                n += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(n, entries.len());
        }
        #[cfg(not(unix))]
        {
            drop(tree);
            std::fs::remove_file(&path).unwrap();
        }
    }
    #[test]
    fn empty_tree() {
        let path = std::env::temp_dir().join(format!("maple-tree-{}", uuid::Uuid::new_v4()));
        write(&path, vec![]).unwrap();
        Tree::open(&path)
            .unwrap()
            .visit(Bounds::new(0., 0., 1., 1.).unwrap(), |_| panic!("empty"))
            .unwrap();
        std::fs::remove_file(path).unwrap();
    }
}
