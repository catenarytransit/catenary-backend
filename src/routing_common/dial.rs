//! Exact integer monotone radix queue for lower-bound Dijkstra. The old
//! second-resolution Dial array initialized 432,001 Vec headers per query.
//! Radix buckets are logarithmic in the integer key width, not the horizon.

pub(crate) struct Dial<T, F> {
    get_bucket: F,
    last: usize,
    size: usize,
    max_bucket: usize,
    buckets: Vec<Vec<T>>,
}

impl<T, F: Fn(&T) -> usize> Dial<T, F> {
    pub(crate) fn new(max_bucket: usize, get_bucket: F) -> Self {
        Self {
            get_bucket,
            last: 0,
            size: 0,
            max_bucket,
            buckets: (0..=usize::BITS).map(|_| Vec::new()).collect(),
        }
    }

    fn bucket(last: usize, key: usize) -> usize {
        (usize::BITS - (last ^ key).leading_zeros()) as usize
    }

    pub(crate) fn push(&mut self, element: T) {
        let key = (self.get_bucket)(&element);
        assert!(key <= self.max_bucket);
        // Dijkstra with nonnegative edges never rewinds after a pop. Retain
        // the original queue contract for other users and tests.
        if key < self.last {
            self.last = key;
            let old = std::mem::replace(
                &mut self.buckets,
                (0..=usize::BITS).map(|_| Vec::new()).collect(),
            );
            for bucket in old {
                for item in bucket {
                    let i = Self::bucket(self.last, (self.get_bucket)(&item));
                    self.buckets[i].push(item);
                }
            }
        }
        let i = Self::bucket(self.last, key);
        self.buckets[i].push(element);
        self.size += 1;
    }

    pub(crate) fn pop(&mut self) -> Option<T> {
        if self.size == 0 {
            return None;
        }
        if self.buckets[0].is_empty() {
            let i = (1..self.buckets.len())
                .find(|&i| !self.buckets[i].is_empty())
                .unwrap();
            self.last = self.buckets[i].iter().map(&self.get_bucket).min().unwrap();
            let items = std::mem::take(&mut self.buckets[i]);
            for item in items {
                let j = Self::bucket(self.last, (self.get_bucket)(&item));
                self.buckets[j].push(item);
            }
        }
        self.size -= 1;
        self.buckets[0].pop()
    }

    pub(crate) fn n_buckets(&self) -> usize {
        self.max_bucket + 1
    }
}

#[derive(Default)]
pub(crate) struct DijkstraStats {
    pub settled: u64,
    pub edges: u64,
    pub realtime_edges: u64,
}

// Sparse CSR keyed by the original (possibly very large) location IDs.
// A 64-location block stores a presence bitmap and the first compact row ID.
// Rank within that bitmap identifies a row without hashing or allocating a
// Vec/offset per location. Pages of 64 blocks are allocated only if populated,
// keeping even distant sparse updates cheap. Only occupied rows have offsets
// and edge payloads.
#[derive(Clone, Copy, Default)]
struct SparseRowBlock {
    present: u64,
    first_row: usize,
}

const BLOCKS_PER_PAGE: usize = 64;

#[derive(Default)]
pub(crate) struct SparseAdjacency<T> {
    pages: Vec<Option<Box<[SparseRowBlock; BLOCKS_PER_PAGE]>>>,
    offsets: Vec<usize>,
    values: Vec<T>,
}

impl<T> SparseAdjacency<T> {
    /// Entries must be grouped by nondecreasing source ID. Preserve their
    /// within-row order; callers choose the deterministic edge ordering.
    pub(crate) fn from_sorted_entries(entries: impl IntoIterator<Item = (usize, T)>) -> Self {
        let mut graph = Self {
            pages: Vec::new(),
            offsets: Vec::new(),
            values: Vec::new(),
        };
        let mut previous = None;
        for (source, value) in entries {
            if previous != Some(source) {
                assert!(previous.is_none_or(|old| old < source));
                let block_index = source / 64;
                let page_index = block_index / BLOCKS_PER_PAGE;
                if graph.pages.len() <= page_index {
                    graph.pages.resize_with(page_index + 1, || None);
                }
                let page = graph.pages[page_index].get_or_insert_with(|| {
                    Box::new([SparseRowBlock::default(); BLOCKS_PER_PAGE])
                });
                let block = &mut page[block_index % BLOCKS_PER_PAGE];
                if block.present == 0 {
                    block.first_row = graph.offsets.len();
                }
                block.present |= 1u64 << (source % 64);
                graph.offsets.push(graph.values.len());
                previous = Some(source);
            }
            graph.values.push(value);
        }
        if previous.is_some() {
            graph.offsets.push(graph.values.len());
        }
        graph
    }

    pub(crate) fn row(&self, source: usize) -> &[T] {
        let block_index = source / 64;
        let Some(page) = self.pages.get(block_index / BLOCKS_PER_PAGE).and_then(Option::as_deref) else {
            return &[];
        };
        let block = &page[block_index % BLOCKS_PER_PAGE];
        let bit = 1u64 << (source % 64);
        if block.present & bit == 0 {
            return &[];
        }
        let row = block.first_row + (block.present & (bit - 1)).count_ones() as usize;
        &self.values[self.offsets[row]..self.offsets[row + 1]]
    }

    pub(crate) fn row_count(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }
}

/// Traverse the static CSR and optional sparse realtime shortcuts, as in Nigiri.
/// Duration arithmetic is widened before comparison.
pub(crate) fn dijkstra<F: Fn(&(u32, usize)) -> usize>(
    offsets: &[usize],
    edges: &[(u32, u32)],
    queue: &mut Dial<(u32, usize), F>,
    distances: &mut [u32],
    max_distance: u32,
    realtime: Option<&SparseAdjacency<(u32, u32)>>,
) -> DijkstraStats {
    let mut stats = DijkstraStats::default();
    while let Some((distance, stop)) = queue.pop() {
        if distances[stop] < distance {
            continue;
        }
        stats.settled += 1;
        let extra = realtime.map_or(&[][..], |graph| graph.row(stop));
        stats.realtime_edges += extra.len() as u64;
        for &(target, duration) in edges[offsets[stop]..offsets[stop + 1]].iter().chain(extra) {
            stats.edges += 1;
            let target = target as usize;
            let new_distance = u64::from(distance) + u64::from(duration);
            if new_distance < u64::from(distances[target])
                && new_distance < queue.n_buckets() as u64
                && new_distance < u64::from(max_distance)
            {
                distances[target] = new_distance as u32;
                queue.push((new_distance as u32, target));
            }
        }
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_rows_preserve_order_and_skip_empty_blocks() {
        let graph = SparseAdjacency::from_sorted_entries([
            (0, 10u32), (0, 11), (63, 20), (64, 30), (511, 40), (513, 50), (100_000, 60),
        ]);
        assert_eq!(graph.row_count(), 6);
        assert_eq!(graph.pages.iter().filter(|p| p.is_some()).count(), 2);
        assert_eq!(graph.row(0), &[10, 11]);
        assert_eq!(graph.row(63), &[20]);
        assert_eq!(graph.row(64), &[30]);
        assert_eq!(graph.row(511), &[40]);
        assert_eq!(graph.row(513), &[50]);
        assert_eq!(graph.row(100_000), &[60]);
        for missing in [1, 62, 65, 128, 510, 512, 514, usize::MAX] {
            assert!(graph.row(missing).is_empty());
        }
        let empty = SparseAdjacency::<u32>::default();
        assert_eq!(empty.row_count(), 0);
        assert!(empty.row(0).is_empty());
    }

    #[test]
    fn compressed_realtime_adjacency_matches_combined_dijkstra() {
        let offsets = [0, 1, 2, 2, 2];
        let edges = [(1, 10), (2, 10)];
        let realtime = SparseAdjacency::from_sorted_entries([(0, (2, 3)), (2, (3, 4))]);
        let mut queue = Dial::new(100, |label: &(u32, usize)| label.0 as usize);
        let mut distances = [0, u32::MAX, u32::MAX, u32::MAX];
        queue.push((0, 0));
        let stats = dijkstra(&offsets, &edges, &mut queue, &mut distances, u32::MAX, Some(&realtime));
        assert_eq!(distances, [0, 10, 3, 7]);
        assert_eq!(stats.realtime_edges, 2);
        let mut combined_queue = Dial::new(100, |label: &(u32, usize)| label.0 as usize);
        let mut combined = [0, u32::MAX, u32::MAX, u32::MAX];
        combined_queue.push((0, 0));
        dijkstra(&[0, 2, 3, 4, 4], &[(1, 10), (2, 3), (2, 10), (3, 4)],
                 &mut combined_queue, &mut combined, u32::MAX, None);
        assert_eq!(distances, combined);
    }

    #[test]
    fn radix_queue_matches_sorted_keys_across_boundaries() {
        let mut q = Dial::new(432_000, |x: &usize| *x);
        let mut expected = Vec::new();
        let mut seed = 37usize;
        for _ in 0..10_000 {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let key = seed % 432_001;
            q.push(key);
            expected.push(key);
        }
        expected.sort_unstable();
        for key in expected {
            assert_eq!(q.pop(), Some(key));
        }
        assert_eq!(q.pop(), None);
    }

    #[test]
    fn equal_distances_are_lifo_and_a_smaller_key_rewinds_the_cursor() {
        let mut queue = Dial::new(100, |label: &(usize, char)| label.0);
        queue.push((90, 'a'));
        queue.push((10, 'b'));
        queue.push((10, 'c'));
        assert_eq!(queue.pop(), Some((10, 'c')));
        assert_eq!(queue.pop(), Some((10, 'b')));
        queue.push((0, 'd'));
        assert_eq!(queue.pop(), Some((0, 'd')));
        assert_eq!(queue.pop(), Some((90, 'a')));
        assert_eq!(queue.pop(), None);
        assert_eq!(queue.n_buckets(), 101);
    }
}
