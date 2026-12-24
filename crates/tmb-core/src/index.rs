//! Per-key column blocks: monolithic `[inv][dict][fwd]` for low cardinality and
//! `[exists][mini_block..][dict][fwd]` for high cardinality (uncompressed payload codecs).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StringArray};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use roaring::RoaringBitmap;

use crate::codec::{get_varint, put_varint};
use crate::error::{corrupt, Result};
use crate::format::{Cur, KeyMeta};

const TAG_SINGLETON: u8 = 0;
const TAG_ROARING: u8 = 1;

fn put_u32(b: &mut Vec<u8>, v: u32) {
    b.extend_from_slice(&v.to_le_bytes());
}

fn serialize(bm: &RoaringBitmap) -> Vec<u8> {
    // `optimize()` turns contiguous series_id runs into compact run containers
    // (cardinality-ordered sorting makes those runs common).
    let mut bm = bm.clone();
    bm.optimize();
    let mut out = Vec::with_capacity(bm.serialized_size());
    bm.serialize_into(&mut out).expect("vec write");
    out
}

fn deserialize(b: &[u8]) -> Result<RoaringBitmap> {
    RoaringBitmap::deserialize_from(b).or_else(|e| corrupt(format!("roaring: {e}")))
}

/// `(value -> postings)`, values in sorted order (`local_val_id` order).
fn postings_of<'a>(entries: &[(u32, &'a str)]) -> BTreeMap<&'a str, RoaringBitmap> {
    let mut postings: BTreeMap<&str, RoaringBitmap> = BTreeMap::new();
    for &(sid, v) in entries {
        postings.entry(v).or_default().insert(sid);
    }
    postings
}

fn vid_map<'a>(postings: &BTreeMap<&'a str, RoaringBitmap>) -> BTreeMap<&'a str, u32> {
    postings.keys().enumerate().map(|(i, v)| (*v, i as u32)).collect()
}

/// Longest common byte prefix of two strings.
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// `[cardinality][prefix_len][prefix][suffix_lens: V LEB128][suffixes]`
///
/// The values are strictly sorted, so the byte prefix shared by the first and the last one is the
/// prefix of all of them: one copy of it replaces one copy per value.
fn encode_dict(values: &[&str]) -> Vec<u8> {
    let mut dict = Vec::new();
    put_u32(&mut dict, values.len() as u32);
    let Some(first) = values.first() else { return dict };
    let bytes = first.as_bytes();
    let prefix_len = common_prefix(bytes, values[values.len() - 1].as_bytes());
    put_u32(&mut dict, prefix_len as u32);
    dict.extend_from_slice(&bytes[..prefix_len]);
    for v in values {
        put_varint(&mut dict, (v.len() - prefix_len) as u32);
    }
    for v in values {
        dict.extend_from_slice(&v.as_bytes()[prefix_len..]);
    }
    dict
}

/// 9-byte posting directory + concatenated Roaring payloads (offsets relative to the payload).
fn build_postings<'a>(bms: impl Iterator<Item = &'a RoaringBitmap>) -> (Vec<u8>, Vec<u8>) {
    let mut dir = Vec::new();
    let mut payload = Vec::new();
    for bm in bms {
        if bm.len() == 1 {
            dir.push(TAG_SINGLETON);
            put_u32(&mut dir, bm.min().unwrap());
            put_u32(&mut dir, 0);
        } else {
            let s = serialize(bm);
            dir.push(TAG_ROARING);
            put_u32(&mut dir, payload.len() as u32);
            put_u32(&mut dir, s.len() as u32);
            payload.extend_from_slice(&s);
        }
    }
    (dir, payload)
}

/// `[count][sids_len][delta varints][vids_len][varints]` over strictly ascending `series_id`s.
fn build_fwd(entries: &[(u32, &str)], vid: &BTreeMap<&str, u32>) -> Vec<u8> {
    let (mut sids, mut vids) = (Vec::new(), Vec::new());
    let mut prev = 0;
    for &(sid, v) in entries {
        put_varint(&mut sids, sid - prev);
        put_varint(&mut vids, vid[v]);
        prev = sid;
    }
    let mut fwd = Vec::new();
    put_u32(&mut fwd, entries.len() as u32);
    put_u32(&mut fwd, sids.len() as u32);
    fwd.extend_from_slice(&sids);
    put_u32(&mut fwd, vids.len() as u32);
    fwd.extend_from_slice(&vids);
    fwd
}

/// `[bitmap_len][bitmap]` for the `series_id`s that possess the key.
fn build_exists(entries: &[(u32, &str)]) -> Vec<u8> {
    let exists = serialize(&RoaringBitmap::from_sorted_iter(entries.iter().map(|e| e.0)).expect("sorted sids"));
    let mut out = Vec::new();
    put_u32(&mut out, exists.len() as u32);
    out.extend_from_slice(&exists);
    out
}

pub fn decode_exists(b: &[u8]) -> Result<RoaringBitmap> {
    let mut c = Cur::new(b);
    let n = c.u32()? as usize;
    deserialize(c.take(n)?)
}

/// Uncompressed `(inv, dict, fwd)` payloads for one key.
/// `entries` are `(series_id, value)` sorted by strictly ascending series_id.
pub fn build_key_payloads(entries: &[(u32, &str)]) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let postings = postings_of(entries);
    let card = postings.len() as u32;
    let exists = serialize(&RoaringBitmap::from_sorted_iter(entries.iter().map(|e| e.0)).expect("sorted sids"));

    let mut inv = Vec::new();
    put_u32(&mut inv, card);
    put_u32(&mut inv, exists.len() as u32);
    inv.extend_from_slice(&exists);
    let (dir, payload) = build_postings(postings.values());
    inv.extend_from_slice(&dir);
    inv.extend_from_slice(&payload);

    let values: Vec<&str> = postings.keys().copied().collect();
    let fwd = build_fwd(entries, &vid_map(&postings));
    (inv, encode_dict(&values), fwd)
}

/// One mini-block's uncompressed bytes.
pub struct MiniBlockPayload {
    pub first_val: String,
    pub last_val: String,
    pub first_vid: u32,
    pub val_count: u32,
    pub bytes: Vec<u8>,
}

/// Uncompressed `[exists][mini_block_0..B-1][dict][fwd]` payloads for a high-cardinality key.
pub struct BlockedKeyPayloads {
    pub cardinality: u32,
    pub exists: Vec<u8>,
    pub mini_blocks: Vec<MiniBlockPayload>,
    pub dict: Vec<u8>,
    pub fwd: Vec<u8>,
}

/// Mini-block `bytes`: `[dict_b_len][dict_b][posting_dir (val_count * 9)][postings_payload]`.
/// Postings are block-local: `local_val_id` restarts at 0 in every mini-block.
pub fn build_blocked_key_payloads(entries: &[(u32, &str)]) -> BlockedKeyPayloads {
    let postings = postings_of(entries);
    let card = postings.len() as u32;
    let block_size = crate::format::mini_block_size(card);
    let values: Vec<&str> = postings.keys().copied().collect();
    let bms: Vec<&RoaringBitmap> = postings.values().collect();

    let mut mini_blocks = Vec::new();
    for (i, chunk) in values.chunks(block_size as usize).enumerate() {
        let first_vid = i as u32 * block_size;
        let dict_b = encode_dict(chunk);
        let (dir, payload) = build_postings(bms[first_vid as usize..first_vid as usize + chunk.len()].iter().copied());
        let mut bytes = Vec::with_capacity(4 + dict_b.len() + dir.len() + payload.len());
        put_u32(&mut bytes, dict_b.len() as u32);
        bytes.extend_from_slice(&dict_b);
        bytes.extend_from_slice(&dir);
        bytes.extend_from_slice(&payload);
        mini_blocks.push(MiniBlockPayload {
            first_val: chunk[0].to_string(),
            last_val: chunk[chunk.len() - 1].to_string(),
            first_vid,
            val_count: chunk.len() as u32,
            bytes,
        });
    }
    BlockedKeyPayloads {
        cardinality: card,
        exists: build_exists(entries),
        mini_blocks,
        dict: encode_dict(&values),
        fwd: build_fwd(entries, &vid_map(&postings)),
    }
}

/// 9-byte posting directory + Roaring payload for one key (or one mini-block).
#[derive(Default)]
struct Postings {
    dir: Vec<u8>,
    payload: Vec<u8>,
}

impl Postings {
    fn posting(&self, vid: u32) -> Result<RoaringBitmap> {
        let Some(e) = self.dir.get(vid as usize * 9..vid as usize * 9 + 9) else {
            return corrupt("posting id out of range");
        };
        let a = u32::from_le_bytes(e[1..5].try_into().unwrap());
        let b = u32::from_le_bytes(e[5..9].try_into().unwrap()) as usize;
        match e[0] {
            TAG_SINGLETON => Ok(RoaringBitmap::from_iter([a])),
            TAG_ROARING => match self.payload.get(a as usize..a as usize + b) {
                Some(s) => deserialize(s),
                None => corrupt("posting out of range"),
            },
            t => corrupt(format!("bad posting tag {t}")),
        }
    }
}

/// Decoded inverted index; postings are decoded lazily.
pub struct InvIndex {
    pub cardinality: u32,
    pub exists: RoaringBitmap,
    postings: Postings,
}

impl InvIndex {
    pub fn decode(b: &[u8]) -> Result<Self> {
        let mut c = Cur::new(b);
        let cardinality = c.u32()?;
        let n = c.u32()? as usize;
        let exists = deserialize(c.take(n)?)?;
        let dir = c.take(cardinality as usize * 9)?.to_vec();
        let payload = c.buf[c.pos..].to_vec();
        Ok(Self { cardinality, exists, postings: Postings { dir, payload } })
    }

    pub fn posting(&self, vid: u32) -> Result<RoaringBitmap> {
        self.postings.posting(vid)
    }
}

/// One decoded mini-block of a high-cardinality key.
pub struct MiniBlock {
    /// Block-local dictionary payload (`[cardinality][prefix_len][prefix][suffix_lens][suffixes]`).
    dict: Vec<u8>,
    postings: Postings,
}

impl MiniBlock {
    pub fn decode(b: &[u8], val_count: u32) -> Result<Self> {
        let mut c = Cur::new(b);
        let n = c.u32()? as usize;
        let dict = c.take(n)?.to_vec();
        let dir = c.take(val_count as usize * 9)?.to_vec();
        let payload = c.buf[c.pos..].to_vec();
        Ok(Self { dict, postings: Postings { dir, payload } })
    }

    /// Block-local dictionary (see [`decode_dict`]).
    pub fn dict(&self) -> Result<ArrayRef> {
        decode_dict(self.dict.clone())
    }

    pub fn posting(&self, vid: u32) -> Result<RoaringBitmap> {
        self.postings.posting(vid)
    }
}

/// Sorted dictionary as an Arrow `StringArray` (shared by every emitted batch).
pub fn decode_dict(b: Vec<u8>) -> Result<ArrayRef> {
    let mut c = Cur::new(&b);
    let v = c.u32()? as usize;
    // An empty dictionary is the bare cardinality, nothing else.
    if v == 0 {
        if c.pos != b.len() {
            return corrupt("trailing bytes in empty dict");
        }
        return Ok(Arc::new(StringArray::from(Vec::<&str>::new())));
    }
    let prefix_len = c.u32()? as usize;
    let prefix = c.take(prefix_len)?;
    let mut lens = Vec::with_capacity(v.min(1 << 16));
    for _ in 0..v {
        lens.push(get_varint(&b, &mut c.pos)? as usize);
    }
    let mut offsets = Vec::with_capacity(v.min(1 << 16) + 1);
    offsets.push(0i32);
    // Not `prefix_len * v`: a corrupt cardinality must not size an allocation.
    let mut buf = Vec::with_capacity(b.len());
    for len in lens {
        buf.extend_from_slice(prefix);
        buf.extend_from_slice(c.take(len)?);
        offsets.push(i32::try_from(buf.len()).or_else(|_| corrupt("dict offset overflow"))?);
    }
    if c.pos != b.len() {
        return corrupt("trailing bytes in dict");
    }
    // The writer only ever emitted valid UTF-8; a corrupt payload must not reach Arrow unchecked.
    std::str::from_utf8(&buf).or_else(|_| corrupt("invalid utf8 in dict"))?;
    let arr = StringArray::try_new(OffsetBuffer::new(ScalarBuffer::from(offsets)), Buffer::from(buf), None)?;
    Ok(Arc::new(arr))
}

/// Binary search a sorted dict for `v`.
pub fn dict_lookup(dict: &ArrayRef, v: &str) -> Option<u32> {
    let s = dict.as_string::<i32>();
    let (mut lo, mut hi) = (0, s.len());
    while lo < hi {
        let mid = (lo + hi) / 2;
        if s.value(mid) < v {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    (lo < s.len() && s.value(lo) == v).then_some(lo as u32)
}

/// Literal prefix every value matching `pat` must start with, or `None` when the pattern
/// offers no sound prefix. Never returns a prefix that a matching value could violate:
/// top-level alternation, inline flags and a `?`/`*`/`{` quantifier on the last literal
/// char all bail out or drop that char.
pub fn anchored_literal_prefix(pat: &str) -> Option<String> {
    if has_top_level_alternation_or_flags(pat) {
        return None;
    }
    let mut chars = pat.strip_prefix('^')?.chars().peekable();
    let mut prefix = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            // Escapes: only punctuation/space escapes are literal characters; `\d`, `\n`, `\x41`
            // and friends are not, so stop before them (the prefix so far is still sound).
            '\\' => match chars.next()? {
                c if c.is_ascii_alphanumeric() => break,
                c => prefix.push(c),
            },
            '.' | '*' | '+' | '?' | '[' | ']' | '{' | '}' | '^' | '$' | '(' | ')' => {
                // A char that may repeat zero times must not stay in the prefix (`^abc?` -> "ab").
                if matches!(ch, '?' | '*' | '{') {
                    prefix.pop();
                }
                break;
            }
            c => prefix.push(c),
        }
    }
    (!prefix.is_empty()).then_some(prefix)
}

/// True when the pattern can match a value that does not start with its leading literal run:
/// an unescaped `|` at parenthesis depth 0 or inline flags `(?`, both outside `[...]`
/// (where `\` escapes apply and a leading `]` is a literal).
fn has_top_level_alternation_or_flags(pat: &str) -> bool {
    let mut chars = pat.chars().peekable();
    let mut depth = 0usize;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                chars.next();
            }
            '[' => {
                if chars.peek() == Some(&'^') {
                    chars.next();
                }
                if chars.peek() == Some(&']') {
                    chars.next(); // `[]` / `[^]`: a literal `]`, not the class end
                }
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        chars.next();
                    } else if c == ']' {
                        break;
                    }
                }
            }
            '(' => {
                depth += 1;
                if chars.peek() == Some(&'?') {
                    return true;
                }
            }
            ')' => depth = depth.saturating_sub(1),
            '|' if depth == 0 => return true,
            _ => {}
        }
    }
    false
}

/// Exclusive upper bound on the UTF-8 byte strings starting with `prefix`:
/// increment the last non-`0xFF` byte, dropping trailing `0xFF`s. `None` if unbounded.
pub fn prefix_upper_bound(prefix: &str) -> Option<Vec<u8>> {
    let mut hi = prefix.as_bytes().to_vec();
    while let Some(last) = hi.last_mut() {
        if *last < 0xFF {
            *last += 1;
            return Some(hi);
        }
        hi.pop();
    }
    None
}

/// Mini-block indices that may hold a value starting with `prefix`.
pub fn mini_blocks_for_prefix(key: &KeyMeta, prefix: &str) -> Vec<usize> {
    let lo = prefix.as_bytes();
    let hi = prefix_upper_bound(prefix);
    key.mini_blocks
        .iter()
        .enumerate()
        .filter(|(_, mb)| {
            mb.last_val.as_bytes() >= lo && hi.as_ref().is_none_or(|hi| mb.first_val.as_bytes() < hi.as_slice())
        })
        .map(|(i, _)| i)
        .collect()
}

/// The single mini-block whose `[first_val, last_val]` contains `v` (`None`: no such value).
pub fn mini_block_containing(key: &KeyMeta, v: &str) -> Option<usize> {
    let i = key.mini_blocks.partition_point(|mb| mb.last_val.as_str() < v);
    key.mini_blocks.get(i).filter(|mb| mb.first_val.as_str() <= v).map(|_| i)
}

/// Mini-block indices that may hold a value matching `pat` (all of them when not prunable).
pub fn mini_blocks_for_pattern(key: &KeyMeta, pat: &str) -> Vec<usize> {
    match anchored_literal_prefix(pat) {
        Some(prefix) => mini_blocks_for_prefix(key, &prefix),
        None => (0..key.mini_blocks.len()).collect(),
    }
}

/// Sparse forward map `series_id -> local_val_id`.
pub struct Fwd {
    pub sids: Vec<u32>,
    pub vids: Vec<u32>,
}

impl Fwd {
    pub fn decode(b: &[u8]) -> Result<Self> {
        let mut c = Cur::new(b);
        let n = c.u32()? as usize;
        let len = c.u32()? as usize;
        let sb = c.take(len)?;
        let len = c.u32()? as usize;
        let vb = c.take(len)?;
        let (mut sids, mut vids) = (Vec::with_capacity(n), Vec::with_capacity(n));
        let (mut sp, mut vp, mut sid) = (0, 0, 0u32);
        for i in 0..n {
            let d = get_varint(sb, &mut sp)?;
            if i > 0 && d == 0 {
                return corrupt("fwd sids not strictly increasing");
            }
            sid = sid.checked_add(d).ok_or_else(|| crate::TmbError::Corrupt("fwd sid overflow".into()))?;
            sids.push(sid);
            vids.push(get_varint(vb, &mut vp)?);
        }
        Ok(Self { sids, vids })
    }

    /// Value ids for each of `sorted_sids` (None where the series lacks the key).
    pub fn lookup(&self, sorted_sids: &[u32]) -> Vec<Option<u32>> {
        if sorted_sids.len() * 8 < self.sids.len() {
            return sorted_sids.iter().map(|s| self.sids.binary_search(s).ok().map(|i| self.vids[i])).collect();
        }
        let mut j = 0;
        sorted_sids
            .iter()
            .map(|&s| {
                while j < self.sids.len() && self.sids[j] < s {
                    j += 1;
                }
                (j < self.sids.len() && self.sids[j] == s).then(|| self.vids[j])
            })
            .collect()
    }
}

/// Distinct values in a key's entries.
pub fn key_cardinality(entries: &[(u32, &str)]) -> u32 {
    entries.iter().map(|e| e.1).collect::<HashSet<&str>>().len() as u32
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{MiniBlockMeta, KEY_FLAG_BLOCKED};

    #[test]
    fn key_block_round_trip() {
        let entries = [(0, "b"), (3, "a"), (4, "b"), (9, "c"), (300_000, "b")];
        let (inv, dict, fwd) = build_key_payloads(&entries);
        let inv = InvIndex::decode(&inv).unwrap();
        let dict = decode_dict(dict).unwrap();
        let fwd = Fwd::decode(&fwd).unwrap();
        assert_eq!(inv.cardinality, 3);
        assert_eq!(inv.exists.iter().collect::<Vec<_>>(), vec![0, 3, 4, 9, 300_000]);
        assert_eq!(dict_lookup(&dict, "a"), Some(0));
        assert_eq!(dict_lookup(&dict, "c"), Some(2));
        assert_eq!(dict_lookup(&dict, "bb"), None);
        assert_eq!(inv.posting(0).unwrap().iter().collect::<Vec<_>>(), vec![3]); // singleton
        assert_eq!(inv.posting(1).unwrap().iter().collect::<Vec<_>>(), vec![0, 4, 300_000]); // roaring
        assert!(inv.posting(3).is_err());
        assert_eq!(fwd.sids, vec![0, 3, 4, 9, 300_000]);
        assert_eq!(fwd.vids, vec![1, 0, 1, 2, 1]);
        assert_eq!(fwd.lookup(&[1, 3, 9, 10]), vec![None, Some(0), Some(2), None]);
        assert_eq!(fwd.lookup(&[300_000]), vec![Some(1)]);
    }

    fn blocked_key(values: &[String]) -> (KeyMeta, Vec<Vec<u8>>) {
        let entries: Vec<(u32, &str)> = values.iter().enumerate().map(|(i, v)| (i as u32, v.as_str())).collect();
        let p = build_blocked_key_payloads(&entries);
        assert_eq!(p.cardinality, values.len() as u32);
        let mut key = KeyMeta {
            key: crate::AttrKey::new(crate::AttrScope::Resource, "k"),
            cardinality: p.cardinality,
            key_flags: KEY_FLAG_BLOCKED,
            inv_offset: 0,
            inv_len: p.exists.len() as u32,
            dict_offset: 0,
            dict_len: p.dict.len() as u32,
            fwd_offset: 0,
            fwd_len: p.fwd.len() as u32,
            mini_blocks: Vec::new(),
        };
        let mut off = p.exists.len() as u64;
        let mut blocks = Vec::new();
        for mb in p.mini_blocks {
            key.mini_blocks.push(MiniBlockMeta {
                first_val: mb.first_val,
                last_val: mb.last_val,
                first_vid: mb.first_vid,
                val_count: mb.val_count,
                offset: off,
                len: mb.bytes.len() as u32,
            });
            off += mb.bytes.len() as u64;
            blocks.push(mb.bytes);
        }
        key.dict_offset = off;
        (key, blocks)
    }

    #[test]
    fn blocked_key_mini_blocks_round_trip() {
        let values: Vec<String> = (0..1000).map(|i| format!("pod-{i:05}")).collect();
        let (key, blocks) = blocked_key(&values);
        assert_eq!(key.block_size(), 256);
        assert_eq!(blocks.len(), 4);
        assert_eq!(key.mini_blocks.iter().map(|m| m.val_count).sum::<u32>(), 1000);
        assert_eq!(key.mini_blocks[1].first_val, "pod-00256");
        assert_eq!(key.mini_blocks[1].first_vid, 256);

        // Every value lands in exactly one mini-block and its posting points at that series.
        for (i, v) in values.iter().enumerate() {
            let mbi = mini_block_containing(&key, v).unwrap_or_else(|| panic!("{v} not indexed"));
            assert!(key.mini_blocks[mbi].first_val <= *v && *v <= key.mini_blocks[mbi].last_val);
            let mb = MiniBlock::decode(&blocks[mbi], key.mini_blocks[mbi].val_count).unwrap();
            let dict = mb.dict().unwrap();
            let local = dict_lookup(&dict, v).unwrap();
            assert_eq!(&mb.posting(local).unwrap(), &RoaringBitmap::from_iter([i as u32]));
        }
        assert_eq!(mini_block_containing(&key, "pod-99999"), None);
        assert_eq!(mini_block_containing(&key, "a"), None);
        // Anchored prefixes prune to one (or zero) mini-blocks.
        assert_eq!(mini_blocks_for_pattern(&key, "^pod-0042[0-9]$"), vec![1]);
        assert_eq!(mini_blocks_for_pattern(&key, "^pod-0099"), vec![3]);
        assert!(mini_blocks_for_pattern(&key, "^zzz").is_empty());
        assert_eq!(mini_blocks_for_pattern(&key, "pod-0099").len(), 4); // unanchored: no pruning
    }

    #[test]
    fn anchored_literal_prefix_edge_cases() {
        let cases = [
            ("^abc", Some("abc")),
            ("^svc-07-pod-000[0-9]$", Some("svc-07-pod-000")),
            ("^abc?", Some("ab")),
            ("^ab*", Some("a")),
            ("^a*", None),
            ("^ab{0,2}", Some("a")),
            ("^ab+", Some("ab")),
            ("^a|b", None),
            ("^svc-(01|02)", Some("svc-")),
            ("(?i)^abc", None),
            ("^a(?i)bc", None),
            ("svc-07", None),
            ("^", None),
            ("^$", None),
            ("^abc$", Some("abc")),
            (r"^a\.b", Some("a.b")),
            (r"^a\d", Some("a")),
            (r"^a\|b", Some("a|b")),
            ("^a[|]b", Some("a")),
            ("^é1", Some("é1")),
            // Top-level alternation or inline flags after the literal run.
            ("^abc[0-9]|xyz", None),
            ("^abc(0|1)|zzz", None),
            ("^abc.*(?i)z", None),
            ("^abc[a|b]", Some("abc")),
            ("^abc[^]]", Some("abc")),
            ("^a(?:b|c)", None),
        ];
        for (pat, want) in cases {
            assert_eq!(anchored_literal_prefix(pat).as_deref(), want, "{pat}");
        }
    }

    #[test]
    fn prefix_upper_bound_edge_cases() {
        assert_eq!(prefix_upper_bound("abc").unwrap(), b"abd");
        // 'ÿ' is [0xC3, 0xBF]: only the last byte moves.
        assert_eq!(prefix_upper_bound("a\u{ff}").unwrap(), [b'a', 0xC3, 0xC0]);
        assert_eq!(prefix_upper_bound(""), None);
    }

    /// A pruned prefix must never drop a mini-block that a matching value lives in.
    #[test]
    fn prefix_pruning_has_no_false_negatives() {
        let values: Vec<String> =
            ["aaa", "abc", "aab", "bcd"].iter().flat_map(|p| (0..150).map(move |i| format!("{p}{i:03}"))).collect();
        let entries: Vec<(u32, &str)> = values.iter().enumerate().map(|(i, v)| (i as u32, v.as_str())).collect();
        let p = build_blocked_key_payloads(&entries);
        let key = KeyMeta {
            key: crate::AttrKey::new(crate::AttrScope::Resource, "k"),
            cardinality: p.cardinality,
            key_flags: KEY_FLAG_BLOCKED,
            inv_offset: 0,
            inv_len: 0,
            dict_offset: 0,
            dict_len: 0,
            fwd_offset: 0,
            fwd_len: 0,
            mini_blocks: p
                .mini_blocks
                .iter()
                .map(|mb| MiniBlockMeta {
                    first_val: mb.first_val.clone(),
                    last_val: mb.last_val.clone(),
                    first_vid: mb.first_vid,
                    val_count: mb.val_count,
                    offset: 0,
                    len: 0,
                })
                .collect(),
        };
        assert!(key.mini_blocks.len() > 1);
        for pat in
            ["^aaa", "^abc", "^aab", "^aaa1", "^b", "^a..0", "^a{3}", "^aa?b", "^", "a", "^(a|b)", "^aaa[0-9]|bcd"]
        {
            let r = regex::Regex::new(pat).unwrap();
            let kept = mini_blocks_for_pattern(&key, pat);
            for v in &values {
                if r.is_match(v) {
                    let mbi = mini_block_containing(&key, v).unwrap();
                    assert!(kept.contains(&mbi), "{pat}: dropped mini-block holding {v}");
                }
            }
        }
    }

    fn dict_values(dict: Vec<u8>) -> Vec<String> {
        let arr = decode_dict(dict).unwrap();
        let s = arr.as_string::<i32>();
        (0..s.len()).map(|i| s.value(i).to_string()).collect()
    }

    /// A 10,000-pod dictionary stores its shared prefix once and round-trips exactly.
    #[test]
    fn dict_strips_the_common_prefix() {
        let values: Vec<String> = (0..10_000).map(|i| format!("svc-07-pod-{i:04}")).collect();
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let flat: usize = refs.iter().map(|v| v.len()).sum();
        let dict = encode_dict(&refs);
        println!("10k pods: {flat} B flat -> {} B with the common prefix", dict.len());
        assert!(dict.len() * 4 < flat * 3, "{} B vs {flat} B flat", dict.len());
        assert_eq!(dict_values(dict), values);
    }

    /// Empty strings, single-byte values and multibyte UTF-8: the byte prefix may end inside a
    /// codepoint, yet prefix + suffix always concatenates back to the original valid UTF-8.
    #[test]
    fn dict_prefix_handles_multibyte_and_empty_values() {
        for values in [
            vec![],
            vec![""],
            vec!["", "a"],
            vec!["a", "ab", "abc"],
            vec!["é1", "é2", "é3"],
            vec!["é", "éa", "éé"],
            vec!["日本語", "日本語x"],
            vec!["zzz"],
        ] {
            let dict = encode_dict(&values);
            assert_eq!(dict_values(dict), values);
        }
        // `é` is [0xC3, 0xA9]: the prefix of `é`/`éé` is those two bytes, so slicing the suffixes
        // cannot produce invalid UTF-8 — but a corrupt payload must be rejected, not trusted.
        let dict = encode_dict(&["é", "éa", "éé"]);
        for cut in 0..dict.len() {
            assert!(decode_dict(dict[..cut].to_vec()).is_err(), "cut {cut}");
        }
        let mut bad = encode_dict(&["a", "b"]);
        bad[5] = 0xFF; // first suffix byte
        assert!(decode_dict(bad).is_err(), "invalid utf8");
        assert!(decode_dict(vec![0, 0, 0, 0, 1]).is_err(), "trailing bytes");
    }

    /// Every mini-block dictionary carries the same prefix logic: a blocked key round-trips.
    #[test]
    fn mini_block_dict_prefix_round_trips() {
        let values: Vec<String> = (0..5000).map(|i| format!("node-{i:05}.example.internal")).collect();
        let (key, blocks) = blocked_key(&values);
        for (mbi, block) in blocks.iter().enumerate() {
            let mb = MiniBlock::decode(block, key.mini_blocks[mbi].val_count).unwrap();
            let dict = mb.dict().unwrap();
            let s = dict.as_string::<i32>();
            let first = key.mini_blocks[mbi].first_vid as usize;
            for i in 0..s.len() {
                assert_eq!(s.value(i), values[first + i]);
            }
        }
    }
}
