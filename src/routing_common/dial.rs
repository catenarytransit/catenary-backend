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

/// Traverse the static CSR and optional sparse realtime shortcuts, as in Nigiri.
/// Duration arithmetic is widened before comparison.
pub(crate) fn dijkstra<F: Fn(&(u32, usize)) -> usize>(
    offsets: &[usize],
    edges: &[(u32, u32)],
    queue: &mut Dial<(u32, usize), F>,
    distances: &mut [u32],
    max_distance: u32,
    realtime: Option<&std::collections::HashMap<usize, Vec<(u32, u32)>>>,
) -> DijkstraStats {
    let mut stats = DijkstraStats::default();
    while let Some((distance, stop)) = queue.pop() {
        if distances[stop] < distance {
            continue;
        }
        stats.settled += 1;
        let extra = realtime
            .and_then(|graph| graph.get(&stop))
            .map_or(&[][..], Vec::as_slice);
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
