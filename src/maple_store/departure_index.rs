//! Per-itinerary start-time index: Elias–Fano times and aligned trip ordinals.
//! A seek does not deserialize trips or allocate an array of timestamps.
use super::elias_fano::{self, EliasFano};
use std::io;
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Maple departure index")
}

pub(super) fn encode(entries: &mut [(u32, u64)]) -> io::Result<Vec<u8>> {
    entries.sort_unstable();
    let times: Vec<_> = entries.iter().map(|&(t, _)| u64::from(t)).collect();
    let ef = elias_fano::encode(&times)?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(ef.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&ef);
    for &(_, ordinal) in entries.iter() {
        bytes.extend_from_slice(&ordinal.to_le_bytes());
    }
    Ok(bytes)
}

pub(super) struct Index<'a> {
    times: EliasFano<'a>,
    ordinals: &'a [u8],
}
impl<'a> Index<'a> {
    pub fn open(bytes: &'a [u8]) -> io::Result<Self> {
        let len = usize::try_from(u64::from_le_bytes(
            bytes
                .get(..8)
                .ok_or_else(bad)?
                .try_into()
                .map_err(|_| bad())?,
        ))
        .map_err(|_| bad())?;
        let end = 8usize.checked_add(len).ok_or_else(bad)?;
        let times = EliasFano::open(bytes.get(8..end).ok_or_else(bad)?)?;
        let ordinals = bytes.get(end..).ok_or_else(bad)?;
        if times.len().checked_mul(8).ok_or_else(bad)? != ordinals.len() {
            return Err(bad());
        }
        Ok(Self { times, ordinals })
    }
    /// Inclusive range, supporting equal starts and GTFS times beyond 24h.
    pub fn range(
        &self,
        min: u32,
        max: u32,
    ) -> io::Result<impl Iterator<Item = io::Result<(u32, u64)>> + '_> {
        let begin = self.times.lower_bound(u64::from(min))?;
        let end = self.times.lower_bound(u64::from(max) + 1)?;
        Ok((begin..end).map(|i| {
            let t = u32::try_from(self.times.get(i)?).map_err(|_| bad())?;
            let at = i * 8;
            let ordinal =
                u64::from_le_bytes(self.ordinals[at..at + 8].try_into().map_err(|_| bad())?);
            Ok((t, ordinal))
        }))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn seek_matches_sorted_scan() {
        let mut input = vec![(97000, 4), (90000, 5), (20, 2), (90000, 0), (u32::MAX, 3)];
        let bytes = encode(&mut input).unwrap();
        let index = Index::open(&bytes).unwrap();
        for (min, max) in [
            (0, 19),
            (0, 20),
            (90000, 90000),
            (89000, 100000),
            (0, u32::MAX),
            (u32::MAX, u32::MAX),
        ] {
            let actual = index
                .range(min, max)
                .unwrap()
                .collect::<io::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                actual,
                input
                    .iter()
                    .copied()
                    .filter(|(t, _)| *t >= min && *t <= max)
                    .collect::<Vec<_>>()
            );
        }
        for i in 0..bytes.len() {
            assert!(Index::open(&bytes[..i]).is_err());
        }
    }
}
