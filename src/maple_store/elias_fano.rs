//! Little-endian Elias–Fano for nondecreasing u64 sequences. Select samples
//! every 64 values bound the number of set bits visited by random access.
use std::io::{self, ErrorKind};

fn invalid() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "invalid Elias–Fano sequence")
}
fn get_u64(bytes: &[u8], at: usize) -> io::Result<u64> {
    let end = at.checked_add(8).ok_or_else(invalid)?;
    Ok(u64::from_le_bytes(
        bytes
            .get(at..end)
            .ok_or_else(invalid)?
            .try_into()
            .map_err(|_| invalid())?,
    ))
}
fn usize_of(v: u64) -> io::Result<usize> {
    usize::try_from(v).map_err(|_| invalid())
}
fn bytes_for(bits: usize) -> usize {
    bits.div_ceil(8)
}

pub fn encode(values: &[u64]) -> io::Result<Vec<u8>> {
    if values.windows(2).any(|w| w[0] > w[1]) {
        return Err(invalid());
    }
    let n = values.len();
    let max = values.last().copied().unwrap_or(0);
    let ratio = max / (n.max(1) as u64);
    let l = if ratio == 0 {
        0
    } else {
        63 - ratio.leading_zeros() as usize
    };
    let low_len = bytes_for(n.checked_mul(l).ok_or_else(invalid)?);
    let high_bits = usize_of(max >> l)?.checked_add(n).ok_or_else(invalid)?;
    let high_len = bytes_for(high_bits);
    let samples = n.div_ceil(64);
    let total = 24usize
        .checked_add(low_len)
        .and_then(|x| x.checked_add(high_len))
        .and_then(|x| x.checked_add(samples.checked_mul(8)?))
        .ok_or_else(invalid)?;
    let mut out = vec![0; total];
    out[..8].copy_from_slice(&(n as u64).to_le_bytes());
    out[8..16].copy_from_slice(&max.to_le_bytes());
    out[16..24].copy_from_slice(&(l as u64).to_le_bytes());
    for (i, &v) in values.iter().enumerate() {
        for bit in 0..l {
            if (v >> bit) & 1 != 0 {
                let pos = i * l + bit;
                out[24 + pos / 8] |= 1 << (pos % 8);
            }
        }
        let pos = usize_of(v >> l)?.checked_add(i).ok_or_else(invalid)?;
        out[24 + low_len + pos / 8] |= 1 << (pos % 8);
        if i % 64 == 0 {
            let at = 24 + low_len + high_len + (i / 64) * 8;
            out[at..at + 8].copy_from_slice(&(pos as u64).to_le_bytes());
        }
    }
    Ok(out)
}

/// Borrowed view, including the select index. No heap allocations on open.
pub struct EliasFano<'a> {
    n: usize,
    max: u64,
    l: usize,
    low: &'a [u8],
    high: &'a [u8],
    samples: &'a [u8],
}
impl<'a> EliasFano<'a> {
    pub fn open(bytes: &'a [u8]) -> io::Result<Self> {
        let n = usize_of(get_u64(bytes, 0)?)?;
        let max = get_u64(bytes, 8)?;
        let l = usize_of(get_u64(bytes, 16)?)?;
        if l >= 64 || (n == 0 && max != 0) {
            return Err(invalid());
        }
        let low_end = 24usize
            .checked_add(bytes_for(n.checked_mul(l).ok_or_else(invalid)?))
            .ok_or_else(invalid)?;
        let high_end = low_end
            .checked_add(bytes_for(
                usize_of(max >> l)?.checked_add(n).ok_or_else(invalid)?,
            ))
            .ok_or_else(invalid)?;
        let end = high_end
            .checked_add(n.div_ceil(64).checked_mul(8).ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
        if end != bytes.len() {
            return Err(invalid());
        }
        Ok(Self {
            n,
            max,
            l,
            low: &bytes[24..low_end],
            high: &bytes[low_end..high_end],
            samples: &bytes[high_end..],
        })
    }
    pub fn len(&self) -> usize {
        self.n
    }
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }
    /// Lower bound in a nondecreasing sequence, including duplicate values.
    pub fn lower_bound(&self, value: u64) -> io::Result<usize> {
        let (mut lo, mut hi) = (0, self.n);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.get(mid)? < value {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }
    pub fn get(&self, i: usize) -> io::Result<u64> {
        if i >= self.n {
            return Err(invalid());
        }
        let mut pos = usize_of(get_u64(self.samples, (i / 64) * 8)?)?;
        let set = |p: usize| {
            self.high
                .get(p / 8)
                .is_some_and(|b| b & (1 << (p % 8)) != 0)
        };
        if !set(pos) {
            return Err(invalid());
        }
        let mut remaining = i % 64;
        while remaining != 0 {
            pos = pos.checked_add(1).ok_or_else(invalid)?;
            let byte = *self.high.get(pos / 8).ok_or_else(invalid)?;
            let masked = byte & (u8::MAX << (pos % 8));
            if masked == 0 {
                pos = (pos / 8 + 1).checked_mul(8).ok_or_else(invalid)? - 1;
            } else {
                pos = pos / 8 * 8 + masked.trailing_zeros() as usize;
                remaining -= 1;
            }
        }
        let high = u64::try_from(pos.checked_sub(i).ok_or_else(invalid)?).map_err(|_| invalid())?;
        if high > (u64::MAX >> self.l) {
            return Err(invalid());
        }
        let mut value = high << self.l;
        for bit in 0..self.l {
            let p = i * self.l + bit;
            if self.low[p / 8] & (1 << (p % 8)) != 0 {
                value |= 1 << bit;
            }
        }
        if value > self.max {
            return Err(invalid());
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn round_trip() {
        let dense: Vec<_> = (0..1025).map(|x| x / 3).collect();
        let sparse: Vec<_> = (0..501).map(|x| x * 123_456_789).collect();
        for values in [
            vec![],
            vec![0],
            vec![u64::MAX],
            vec![0, 0, 5, 10, u64::MAX],
            dense,
            sparse,
        ] {
            let bytes = encode(&values).unwrap();
            let ef = EliasFano::open(&bytes).unwrap();
            assert_eq!(ef.len(), values.len());
            for (i, v) in values.iter().enumerate() {
                assert_eq!(ef.get(i).unwrap(), *v);
            }
            assert!(ef.get(values.len()).is_err());
            for i in 0..bytes.len() {
                assert!(EliasFano::open(&bytes[..i]).is_err());
            }
        }
        assert!(encode(&[3, 2]).is_err());
    }
}
