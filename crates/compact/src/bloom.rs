//! Search filters (`bloom.py`, `dayfilter.py`): one bloom filter per Parquet file over its ID values
//! (`field=value`: `trace_id`, for spans `session_id`, and the `request.id` attribute), and the
//! 12-byte digests of every ID per event hour, which the sealer turns into day filters.

use std::collections::{BTreeMap, BTreeSet};

use blake2::Digest as _;
use leasyd_schema::Signal;

use crate::rows::{Cols, Row};

/// False positives: 1%.
pub const DEFAULT_FPP: f64 = 0.01;
/// Attributes whose values go into the filters.
pub const DEFAULT_BLOOM_ATTRIBUTES: [&str; 1] = ["request.id"];
/// Bytes of a day-filter digest.
pub const DIGEST_BYTES: usize = 12;

/// A bloom filter, as `bloom.Bloom` builds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bloom {
    /// Bits.
    pub m: u64,
    /// Hashes per item.
    pub k: u64,
    /// Distinct items it holds.
    pub n: u64,
    /// The bit array.
    pub bits: Vec<u8>,
}

/// Python's `round()`: half to even.
fn py_round(x: f64) -> f64 {
    x.round_ties_even()
}

impl Bloom {
    /// An empty filter sized for `n` items.
    #[must_use]
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "as Python"
    )]
    pub fn for_capacity(n: u64, fpp: f64) -> Self {
        let n1 = n.max(1) as f64;
        let ln2 = std::f64::consts::LN_2;
        let m = ((-n1 * fpp.ln()) / (ln2 * ln2)).ceil().max(64.0) as u64;
        let m = m.div_ceil(8) * 8;
        let k = (py_round(m as f64 / n1 * ln2) as u64).max(1);
        Self {
            m,
            k,
            n,
            bits: vec![0; usize::try_from(m.div_ceil(8)).unwrap_or(0)],
        }
    }

    /// Adds one item.
    pub fn add(&mut self, item: &str) {
        self.add_digest(&item_digest(item));
    }

    /// Adds an item by its 16-byte digest (`item_digest`).
    pub fn add_digest(&mut self, d: &[u8; 16]) {
        let h1 = u128::from(u64::from_le_bytes(d[..8].try_into().unwrap_or([0; 8])));
        let h2 = u128::from(u64::from_le_bytes(d[8..].try_into().unwrap_or([0; 8])) | 1);
        let m = u128::from(self.m);
        for i in 0..u128::from(self.k) {
            let p = usize::try_from((h1 + i * h2) % m).unwrap_or(0);
            self.bits[p >> 3] |= 1 << (p & 7);
        }
    }

    /// A filter holding exactly these distinct items, given by their digests.
    #[must_use]
    pub fn from_digests(digests: &std::collections::HashSet<[u8; 16]>, fpp: f64) -> Self {
        let mut b = Self::for_capacity(digests.len() as u64, fpp);
        for d in digests {
            b.add_digest(d);
        }
        b
    }

    /// A filter holding exactly `terms` (distinct).
    #[must_use]
    pub fn build(terms: &BTreeSet<String>, fpp: f64) -> Self {
        let mut b = Self::for_capacity(terms.len() as u64, fpp);
        for t in terms {
            b.add(t);
        }
        b
    }
}

/// An item's 16-byte digest (blake2b), from which its bit positions come.
#[must_use]
pub fn item_digest(item: &str) -> [u8; 16] {
    let d = blake2::Blake2b::<blake2::digest::consts::U16>::digest(item.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&d);
    out
}

/// `trim()`: `DuckDB` removes space separators (not tabs or newlines).
fn duck_trim(s: &str) -> &str {
    let space = |c: char| {
        matches!(
            c,
            ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}'
        )
    };
    s.trim_matches(space)
}

/// `lower()`: one character at a time (`İ` -> `i`).
fn duck_lower(s: &str) -> String {
    s.chars()
        .flat_map(|c| {
            if c == '\u{130}' {
                vec!['i']
            } else {
                c.to_lowercase().collect()
            }
        })
        .collect()
}

/// A stored term: `field=` + the value trimmed and lower-cased.
#[must_use]
pub fn term(field: &str, value: &str) -> String {
    format!("{field}={}", duck_lower(duck_trim(value)))
}

fn attr<'a>(m: &'a crate::rows::Map, k: &str) -> Option<&'a str> {
    m.iter().find(|(key, _)| key == k).and_then(|(_, v)| v.as_deref())
}

/// The session column of a span (`gen_ai.conversation.id`, `session.id` or `langfuse.session.id`).
#[must_use]
pub fn session_id(attributes: &crate::rows::Map) -> Option<&str> {
    ["gen_ai.conversation.id", "session.id", "langfuse.session.id"]
        .iter()
        .find_map(|k| attr(attributes, k))
        .filter(|s| !s.is_empty())
}

/// A row's ID terms (none for metrics and profiles).
#[must_use]
pub fn terms(row: &Row, attributes: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    let (trace_id, attrs, session) = match &row.cols {
        Cols::Log {
            trace_id, attributes, ..
        } => (trace_id.as_deref(), attributes, None),
        Cols::Span {
            trace_id, attributes, ..
        } => (trace_id.as_deref(), attributes, Some(session_id(attributes))),
        _ => return out,
    };
    if let Some(t) = trace_id {
        out.push(term("trace_id", t));
    }
    if let Some(Some(s)) = session {
        out.push(term("session_id", s));
    }
    for a in attributes {
        if let Some(v) = attr(attrs, a) {
            out.push(term(a, v));
        }
    }
    out
}

/// The filter over some rows.
#[must_use]
pub fn bloom_of<'a>(
    signal: Signal,
    rows: impl Iterator<Item = &'a Row>,
    attributes: &[&str],
    fpp: f64,
) -> Bloom {
    if matches!(signal, Signal::Metrics | Signal::Profiles) {
        return Bloom::for_capacity(0, fpp);
    }
    let set: BTreeSet<String> = rows.flat_map(|r| terms(r, attributes)).collect();
    Bloom::build(&set, fpp)
}

/// A term's day-filter digest (blake2b, 12 bytes).
#[must_use]
pub fn digest(term: &str) -> [u8; DIGEST_BYTES] {
    let d = blake2::Blake2b::<blake2::digest::consts::U12>::digest(term.as_bytes());
    let mut out = [0u8; DIGEST_BYTES];
    out.copy_from_slice(&d);
    out
}

/// Digests of the distinct IDs, by (event day, hour) and group (the digest's byte 8, top 4 bits),
/// each group's digests sorted.
#[must_use]
pub fn day_digests<'a>(
    rows: impl Iterator<Item = &'a Row>,
    attributes: &[&str],
) -> BTreeMap<(String, String), BTreeMap<u8, Vec<u8>>> {
    let mut distinct: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    for r in rows {
        let t = terms(r, attributes);
        if t.is_empty() {
            continue;
        }
        let ts = chrono::DateTime::from_timestamp_micros(r.ts_us()).unwrap_or_default();
        let e = distinct
            .entry((ts.format("%Y-%m-%d").to_string(), ts.format("%H").to_string()))
            .or_default();
        e.extend(t);
    }
    distinct
        .into_iter()
        .map(|(k, terms)| {
            let mut digests: Vec<[u8; DIGEST_BYTES]> = terms.iter().map(|t| digest(t)).collect();
            digests.sort_unstable();
            let mut groups: BTreeMap<u8, Vec<u8>> = BTreeMap::new();
            for d in digests {
                groups.entry(d[8] >> 4).or_default().extend_from_slice(&d);
            }
            (k, groups)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duckdb_text_rules() {
        assert_eq!(term("trace_id", " \t AbC\n "), "trace_id=\t abc\n");
        assert_eq!(term("x", "\u{a0}X\u{a0}"), "x=x");
        assert_eq!(term("x", "ÉÀ İ ẞ Σ"), "x=éà i ß σ");
    }

    #[test]
    fn empty_filter_size() {
        let b = Bloom::for_capacity(0, DEFAULT_FPP);
        assert_eq!((b.m, b.k, b.n, b.bits.len()), (64, 44, 0, 8));
    }
}

/// Hashes per ID in a day or hour filter.
pub const DAY_K: u64 = 7;
/// Groups (files) of a day or hour filter.
pub const GROUPS: u8 = 16;
const BITS_PER_ID: f64 = 9.6;
const MARGIN: f64 = 1.25;
const IDS_PER_SUBSHARD: f64 = 50_000.0;
const MAX_SUBSHARDS: u64 = 256;

/// (sub-shards, bits per sub-shard) for a group of `n` IDs (`dayfilter.geometry`).
#[must_use]
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "as Python"
)]
pub fn geometry(n: u64) -> (u64, u64) {
    let mut subshards = 1u64;
    while subshards < MAX_SUBSHARDS && n as f64 / subshards as f64 > IDS_PER_SUBSHARD {
        subshards *= 2;
    }
    let m = ((n as f64 / subshards as f64 * MARGIN * BITS_PER_ID / 64.0).ceil() * 64.0).max(64.0) as u64;
    (subshards, m)
}

/// One group's filter from its 12-byte digests (repeats allowed) -> (sub-shards, m, distinct IDs, bits):
/// the sub-shards' bit arrays back to back, `m / 8` bytes each (`dayfilter.build_group`).
#[must_use]
pub fn build_group(digests: &[u8]) -> (u64, u64, u64, Vec<u8>) {
    let mut ds: Vec<&[u8]> = digests.chunks_exact(DIGEST_BYTES).collect();
    ds.sort_unstable();
    ds.dedup();
    let n = ds.len() as u64;
    let (subshards, m) = geometry(n);
    let mut bits = vec![0u8; usize::try_from(subshards * m / 8).unwrap_or(0)];
    for d in ds {
        let h1 = u64::from(u32::from_le_bytes([d[0], d[1], d[2], d[3]]));
        let h2 = u64::from(u32::from_le_bytes([d[4], d[5], d[6], d[7]]) | 1);
        let sub = u64::from(u16::from_le_bytes([d[9], d[10]])) & (subshards - 1);
        for i in 0..DAY_K {
            let p = usize::try_from(sub * m + (h1 + i * h2) % m).unwrap_or(0);
            bits[p >> 3] |= 1 << (p & 7);
        }
    }
    (subshards, m, n, bits)
}

#[cfg(test)]
mod day_tests {
    use super::*;

    /// The same filters as `dayfilter.build_group` for 0, 1, 50,001 and 900,000 IDs (one repeated).
    #[test]
    fn same_day_filters_as_python() {
        let want = [
            (
                0,
                1,
                64,
                "af5570f5a1810b7af78caf4bc70a660f0df51e42baf91d4de5b2328de0e83dfc",
            ),
            (
                1,
                1,
                64,
                "0c00560d15cc4248bc26d9d00ee07f03437e6bbbc659bc06315245383b7cdc4d",
            ),
            (
                50_001,
                2,
                300_032,
                "df0f494905ca740ae615e79b35318409caa43fa5f27c2c22a78519cb1fa5b155",
            ),
            (
                900_000,
                32,
                337_536,
                "ab31690ff94b08e2342bcb41ee1d0613f4dbf9d701149c55c7b96ad99dc8fd87",
            ),
        ];
        for (n, s, m, sha) in want {
            let mut d: Vec<u8> = (0..n).flat_map(|i| digest(&format!("id{i}"))).collect();
            if n > 0 {
                d.extend(digest("id0"));
            }
            let (gs, gm, gn, bits) = build_group(&d);
            assert_eq!((gs, gm, gn), (s, m, n as u64), "{n} IDs");
            assert_eq!(crate::pb_hex(&sha2::Sha256::digest(&bits)), sha, "{n} IDs");
        }
    }
}
