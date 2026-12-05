//! A small Bloom filter: "maybe present" or "certainly absent", never a false "absent". Hashes are
//! fixed (FNV-1a with two seeds, double hashing), so filters built anywhere answer the same.

use serde::{Deserialize, Serialize};

/// A Bloom filter over byte strings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bloom {
    /// The bits.
    pub bits: Vec<u64>,
    /// Hashes per item.
    pub k: u32,
}

fn fnv(data: &[u8], seed: u64) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ seed;
    for &b in data {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

impl Bloom {
    /// A filter for about `n` items with a false-positive rate of about 1%.
    #[must_use]
    pub fn for_items(n: usize) -> Self {
        // m = -n ln p / (ln 2)^2 ~ 9.6 bits per item at p = 1%; k = 7.
        let words = (n.max(1) * 10).div_ceil(64).max(1);
        Self {
            bits: vec![0; words],
            k: 7,
        }
    }

    fn positions(&self, item: &[u8]) -> impl Iterator<Item = usize> + '_ {
        let (h1, h2) = (fnv(item, 0), fnv(item, 0x9e37_79b9_7f4a_7c15) | 1);
        let m = (self.bits.len() * 64) as u64;
        (0..u64::from(self.k))
            .map(move |i| usize::try_from(h1.wrapping_add(i.wrapping_mul(h2)) % m).unwrap_or(0))
    }

    /// Adds an item.
    pub fn insert(&mut self, item: &[u8]) {
        let pos: Vec<usize> = self.positions(item).collect();
        for p in pos {
            self.bits[p / 64] |= 1 << (p % 64);
        }
    }

    /// Whether the item may be present (false: certainly absent).
    #[must_use]
    pub fn may_contain(&self, item: &[u8]) -> bool {
        self.positions(item)
            .all(|p| self.bits[p / 64] & (1 << (p % 64)) != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_false_absent_and_few_false_present() {
        let mut b = Bloom::for_items(1000);
        for i in 0..1000 {
            b.insert(format!("item{i}").as_bytes());
        }
        assert!((0..1000).all(|i| b.may_contain(format!("item{i}").as_bytes())));
        let false_present = (0..10_000)
            .filter(|i| b.may_contain(format!("other{i}").as_bytes()))
            .count();
        assert!(false_present < 300, "{false_present} of 10000"); // ~1% expected
    }
}
