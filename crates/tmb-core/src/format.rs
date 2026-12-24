//! Fixed `.tmb` structures: Footer, ChunkDirEntry, TailMeta.

use crate::codec::{decode_timestamps, encode_timestamps, get_varint, put_varint};
use crate::error::{corrupt, Result, TmbError};
use crate::model::{AttrKey, AttrScope, MetricKind, Temporality};

pub const MAGIC: [u8; 4] = *b"TMB\0";
/// v4: lossless decimal-scaled chunk codec (`0x21`), `commonPrefix` dictionaries, 8192-sample
/// chunk cap.
pub const VERSION: u16 = 4;
pub const FLAG_ONE_CHUNK_PER_SERIES: u16 = 0x0001;
pub const CHUNK_FLAG_ZSTD: u8 = 0x02;
/// Keys at or below this cardinality stay one monolithic `[inv][dict][fwd]` block.
pub const DICT_MINI_BLOCK_MIN: u32 = 256;
/// Caps `TailMeta` growth at ~128 mini-block descriptors per key, whatever the cardinality.
pub const MAX_MINI_BLOCKS_PER_KEY: u32 = 128;

/// Values per mini-block for a key with `cardinality` distinct values.
pub fn mini_block_size(cardinality: u32) -> u32 {
    cardinality.div_ceil(MAX_MINI_BLOCKS_PER_KEY).max(DICT_MINI_BLOCK_MIN)
}
pub const KEY_FLAG_MONOLITHIC: u8 = 0;
pub const KEY_FLAG_BLOCKED: u8 = 1;
/// Low nibble TS codec (1 = GorillaDoD), high nibble value codec (1 = GorillaXor).
pub const CODEC_GORILLA: u8 = 0x11;
/// Explicit-bucket histogram chunk (Section 0, spec 11.2).
pub const CODEC_HISTOGRAM: u8 = 0x12;
/// Exponential histogram chunk (Section 0, spec 11.2).
pub const CODEC_EXP_HISTOGRAM: u8 = 0x13;
/// Bit-exact decimal-scaled univariate chunk: `Const`/`DeltaConst`/`Delta`/`Delta2` (VictoriaMetrics
/// `lib/decimal` style) with a `GorillaDoD`/`GorillaXor` sub-stream fallback.
pub const CODEC_VM_DECIMAL: u8 = 0x21;

/// Whether the reader can decode chunk codec `codec`.
pub fn is_known_codec(codec: u8) -> bool {
    matches!(codec, CODEC_GORILLA | CODEC_HISTOGRAM | CODEC_EXP_HISTOGRAM | CODEC_VM_DECIMAL)
}
pub const FOOTER_LEN: usize = 64;
pub const CHUNK_DIR_ENTRY_LEN: usize = 64;
pub const MAX_SAMPLES_PER_CHUNK: usize = 1024;
/// Hard cap a writer may request via `BlockBuilder::with_max_samples_per_chunk`.
pub const MAX_CHUNK_SAMPLES_CAP: usize = 8192;
/// Histogram datapoints are far heavier than raw samples, so their chunks cap at 256.
pub const MAX_HISTOGRAM_SAMPLES_PER_CHUNK: usize = 256;
pub const ZSTD_LEVEL: i32 = 3;
/// Chunks per compressed columnar `ChunkDir` page.
pub const CHUNK_DIR_PAGE_SIZE: usize = 4096;

/// Little-endian bounds-checked reader over a byte slice.
pub(crate) struct Cur<'a> {
    pub buf: &'a [u8],
    pub pos: usize,
}

impl<'a> Cur<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.buf.len());
        let Some(end) = end else {
            return corrupt("unexpected end of section");
        };
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }
    fn arr<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.arr()?))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.arr()?))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.arr()?))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.arr()?))
    }
    pub fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_le_bytes(self.arr()?))
    }
    pub fn string(&mut self) -> Result<String> {
        let n = self.u32()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).or_else(|_| corrupt("invalid utf8"))
    }
}

pub(crate) fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

pub(crate) fn zstd_decompress(data: &[u8], what: &str) -> Result<Vec<u8>> {
    // Streaming decode: frames written by bulk::compress carry the content size,
    // but we do not trust it for capacity.
    zstd::stream::decode_all(data).map_err(|e| TmbError::Corrupt(format!("{what}: zstd: {e}")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Footer {
    pub flags: u16,
    pub num_series: u32,
    pub num_chunks: u32,
    pub min_ts: i64,
    pub max_ts: i64,
    pub series_hashes_offset: u64,
    pub chunk_dir_offset: u64,
    pub tail_meta_offset: u64,
    pub tail_meta_len: u32,
}

impl Footer {
    pub fn one_chunk_per_series(&self) -> bool {
        self.flags & FLAG_ONE_CHUNK_PER_SERIES != 0
    }

    pub fn file_len(&self) -> u64 {
        self.tail_meta_offset + self.tail_meta_len as u64 + FOOTER_LEN as u64
    }

    pub fn encode(&self) -> [u8; FOOTER_LEN] {
        let mut b = Vec::with_capacity(FOOTER_LEN);
        b.extend_from_slice(&MAGIC);
        b.extend_from_slice(&VERSION.to_le_bytes());
        b.extend_from_slice(&self.flags.to_le_bytes());
        b.extend_from_slice(&self.num_series.to_le_bytes());
        b.extend_from_slice(&self.num_chunks.to_le_bytes());
        b.extend_from_slice(&self.min_ts.to_le_bytes());
        b.extend_from_slice(&self.max_ts.to_le_bytes());
        b.extend_from_slice(&self.series_hashes_offset.to_le_bytes());
        b.extend_from_slice(&self.chunk_dir_offset.to_le_bytes());
        b.extend_from_slice(&self.tail_meta_offset.to_le_bytes());
        b.extend_from_slice(&self.tail_meta_len.to_le_bytes());
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        b.try_into().unwrap()
    }

    pub fn decode(b: &[u8]) -> Result<Self> {
        if b.len() != FOOTER_LEN {
            return corrupt("footer length");
        }
        let mut c = Cur::new(b);
        if c.take(4)? != MAGIC {
            return corrupt("bad magic");
        }
        if crc32c::crc32c(&b[..60]) != u32::from_le_bytes(b[60..].try_into().unwrap()) {
            return Err(TmbError::ChecksumMismatch("footer"));
        }
        let version = c.u16()?;
        if version != VERSION {
            return corrupt(format!("unsupported version {version}"));
        }
        let f = Footer {
            flags: c.u16()?,
            num_series: c.u32()?,
            num_chunks: c.u32()?,
            min_ts: c.i64()?,
            max_ts: c.i64()?,
            series_hashes_offset: c.u64()?,
            chunk_dir_offset: c.u64()?,
            tail_meta_offset: c.u64()?,
            tail_meta_len: c.u32()?,
        };
        if f.series_hashes_offset > f.chunk_dir_offset || f.chunk_dir_offset > f.tail_meta_offset {
            return corrupt("footer offsets out of order");
        }
        Ok(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChunkDirEntry {
    pub data_offset: u64,
    pub data_len: u32,
    pub sample_count: u16,
    pub codec: u8,
    pub flags: u8,
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_val: f64,
    pub max_val: f64,
    pub sum_val: f64,
    pub data_crc32c: u32,
    pub series_id: u32,
}

impl ChunkDirEntry {
    pub fn encode_into(&self, b: &mut Vec<u8>) {
        b.extend_from_slice(&self.data_offset.to_le_bytes());
        b.extend_from_slice(&self.data_len.to_le_bytes());
        b.extend_from_slice(&self.sample_count.to_le_bytes());
        b.push(self.codec);
        b.push(self.flags);
        b.extend_from_slice(&self.min_ts.to_le_bytes());
        b.extend_from_slice(&self.max_ts.to_le_bytes());
        b.extend_from_slice(&self.min_val.to_le_bytes());
        b.extend_from_slice(&self.max_val.to_le_bytes());
        b.extend_from_slice(&self.sum_val.to_le_bytes());
        b.extend_from_slice(&self.data_crc32c.to_le_bytes());
        b.extend_from_slice(&self.series_id.to_le_bytes());
    }

    pub fn decode(b: &[u8]) -> Result<Self> {
        if b.len() != CHUNK_DIR_ENTRY_LEN {
            return corrupt("chunk dir entry length");
        }
        let mut c = Cur::new(b);
        let e = ChunkDirEntry {
            data_offset: c.u64()?,
            data_len: c.u32()?,
            sample_count: c.u16()?,
            codec: c.u8()?,
            flags: c.u8()?,
            min_ts: c.i64()?,
            max_ts: c.i64()?,
            min_val: c.f64()?,
            max_val: c.f64()?,
            sum_val: c.f64()?,
            data_crc32c: c.u32()?,
            series_id: c.u32()?,
        };
        if !is_known_codec(e.codec) || e.sample_count == 0 || e.sample_count as usize > MAX_CHUNK_SAMPLES_CAP {
            return corrupt("bad chunk dir entry");
        }
        Ok(e)
    }
}

/// Stored lengths of one compressed `ChunkDir` page (`meta_len` may not be 0; `rollups_len == 0`
/// when every chunk in the page has `sample_count == 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkDirPageMeta {
    pub meta_len: u32,
    pub rollups_len: u32,
}

/// Encodes one columnar `ChunkDir` page (zstd level 3) into `(meta, rollups)` stored bytes.
///
/// `rollups` is empty when every entry has `sample_count == 1`. Entries must be in chunk order
/// with non-decreasing `series_id` and contiguous `data_offset`s; `data_offset`s and `series_id`s
/// are delta-coded, so a page only stores its first values.
pub fn encode_chunk_dir_page(entries: &[ChunkDirEntry]) -> Result<(Vec<u8>, Vec<u8>)> {
    if entries.is_empty() || entries.len() > CHUNK_DIR_PAGE_SIZE {
        return corrupt(format!("chunk dir page count {}", entries.len()));
    }
    let count = entries.len();
    let mut b = Vec::with_capacity(count * 8 + 32);
    b.extend_from_slice(&(count as u16).to_le_bytes());
    b.extend_from_slice(&entries[0].data_offset.to_le_bytes());
    b.extend_from_slice(&entries[0].series_id.to_le_bytes());
    let mut offset = entries[0].data_offset;
    let mut sid = entries[0].series_id;
    for e in entries {
        if e.series_id < sid {
            return corrupt("chunk dir page series_id not sorted");
        }
        if e.data_offset != offset {
            return corrupt("chunk dir page data_offsets not contiguous");
        }
        offset += e.data_len as u64;
        sid = e.series_id;
    }
    for w in entries.windows(2) {
        put_varint(&mut b, w[1].series_id - w[0].series_id);
    }
    for e in entries {
        put_varint(&mut b, e.data_len);
    }
    for e in entries {
        put_varint(&mut b, e.sample_count as u32);
    }
    for e in entries {
        b.push(e.codec);
    }
    for e in entries {
        b.push(e.flags);
    }
    for col in [entries.iter().map(|e| e.min_ts).collect::<Vec<_>>(), entries.iter().map(|e| e.max_ts).collect()] {
        let ts = encode_timestamps(&col);
        b.extend_from_slice(&(ts.len() as u32).to_le_bytes());
        b.extend_from_slice(&ts);
    }
    for e in entries {
        b.extend_from_slice(&e.data_crc32c.to_le_bytes());
    }
    b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
    let meta = zstd::bulk::compress(&b, ZSTD_LEVEL)?;

    let all_one_sample = entries.iter().all(|e| e.sample_count == 1);
    let rollups = if all_one_sample {
        Vec::new()
    } else {
        let mut r = Vec::with_capacity(count * 24 + 4);
        for e in entries {
            r.extend_from_slice(&e.min_val.to_le_bytes());
        }
        for e in entries {
            r.extend_from_slice(&e.max_val.to_le_bytes());
        }
        for e in entries {
            r.extend_from_slice(&e.sum_val.to_le_bytes());
        }
        r.extend_from_slice(&crc32c::crc32c(&r).to_le_bytes());
        zstd::bulk::compress(&r, ZSTD_LEVEL)?
    };
    Ok((meta, rollups))
}

/// Decodes one `meta_p` page back into `expected_count` entries with `min_val`/`max_val`/`sum_val`
/// left as `NaN` (rollups live in the separate `rollups_p` blob).
pub fn decode_chunk_dir_page(stored: &[u8], expected_count: usize) -> Result<Vec<ChunkDirEntry>> {
    let b = zstd_decompress(stored, "chunk dir page")?;
    if b.len() < 6 {
        return corrupt("chunk dir page too short");
    }
    let (payload, crc) = b.split_at(b.len() - 4);
    if crc32c::crc32c(payload) != u32::from_le_bytes(crc.try_into().unwrap()) {
        return Err(TmbError::ChecksumMismatch("chunk dir page"));
    }
    let mut c = Cur::new(payload);
    let count = c.u16()? as usize;
    if count != expected_count || count == 0 || count > CHUNK_DIR_PAGE_SIZE {
        return corrupt(format!("chunk dir page count {count} != {expected_count}"));
    }
    let mut offset = c.u64()?;
    let mut sid = c.u32()? as u64;
    let mut deltas = Vec::with_capacity(count.saturating_sub(1));
    for _ in 1..count {
        deltas.push(get_varint(payload, &mut c.pos)?);
    }
    let mut data_lens = Vec::with_capacity(count);
    let mut sample_counts = Vec::with_capacity(count);
    for _ in 0..count {
        data_lens.push(get_varint(payload, &mut c.pos)?);
    }
    for _ in 0..count {
        sample_counts.push(get_varint(payload, &mut c.pos)?);
    }
    let codec = c.take(count)?.to_vec();
    let flags = c.take(count)?.to_vec();
    let mut cols = [Vec::new(), Vec::new()];
    for col in &mut cols {
        let len = c.u32()? as usize;
        *col = decode_timestamps(c.take(len)?, count)?;
    }
    let crcs = c.take(count * 4)?;
    if c.pos != payload.len() {
        return corrupt("trailing bytes in chunk dir page");
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        if i > 0 {
            sid = match sid.checked_add(deltas[i - 1] as u64) {
                Some(s) if s <= u32::MAX as u64 => s,
                _ => return corrupt("chunk dir page series_id overflow"),
            };
        }
        if sample_counts[i] == 0 || sample_counts[i] > MAX_CHUNK_SAMPLES_CAP as u32 {
            return corrupt("bad chunk dir page sample_count");
        }
        if !is_known_codec(codec[i]) {
            return corrupt("bad chunk dir page codec");
        }
        out.push(ChunkDirEntry {
            data_offset: offset,
            data_len: data_lens[i],
            sample_count: sample_counts[i] as u16,
            codec: codec[i],
            flags: flags[i],
            min_ts: cols[0][i],
            max_ts: cols[1][i],
            min_val: f64::NAN,
            max_val: f64::NAN,
            sum_val: f64::NAN,
            data_crc32c: u32::from_le_bytes(crcs[i * 4..i * 4 + 4].try_into().unwrap()),
            series_id: sid as u32,
        });
        offset += data_lens[i] as u64;
    }
    Ok(out)
}

/// Decodes one `rollups_p` blob into `(min_val, max_val, sum_val)` per chunk, bit-exact.
pub fn decode_chunk_rollups(stored: &[u8], expected_count: usize) -> Result<Vec<(f64, f64, f64)>> {
    let b = zstd_decompress(stored, "chunk rollups")?;
    let need = expected_count * 24 + 4;
    if b.len() != need {
        return corrupt(format!("chunk rollups length {} != {need}", b.len()));
    }
    let (payload, crc) = b.split_at(b.len() - 4);
    if crc32c::crc32c(payload) != u32::from_le_bytes(crc.try_into().unwrap()) {
        return Err(TmbError::ChecksumMismatch("chunk rollups"));
    }
    let vals = |s: &[u8]| s.as_chunks::<8>().0.iter().map(|c| f64::from_le_bytes(*c)).collect::<Vec<_>>();
    let n = expected_count;
    let (min_vals, rest) = payload.split_at(n * 8);
    let (max_vals, sum_vals) = rest.split_at(n * 8);
    let (min_vals, max_vals, sum_vals) = (vals(min_vals), vals(max_vals), vals(sum_vals));
    Ok((0..n).map(|i| (min_vals[i], max_vals[i], sum_vals[i])).collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricMeta {
    pub name: String,
    pub unit: String,
    pub kind: MetricKind,
    pub temporality: Temporality,
    pub is_monotonic: bool,
    pub first_sid: u32,
    pub series_count: u32,
    pub min_ts: i64,
    pub max_ts: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyMeta {
    pub key: AttrKey,
    pub cardinality: u32,
    /// `KEY_FLAG_MONOLITHIC` or `KEY_FLAG_BLOCKED`.
    pub key_flags: u8,
    /// For blocked keys this is `[exists]`; for monolithic keys `[inv]`.
    pub inv_offset: u64,
    pub inv_len: u32,
    pub dict_offset: u64,
    pub dict_len: u32,
    pub fwd_offset: u64,
    pub fwd_len: u32,
    pub mini_blocks: Vec<MiniBlockMeta>,
}

/// One contiguous value range of a blocked key: `[dict_b][postings]` in Section 4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MiniBlockMeta {
    pub first_val: String,
    pub last_val: String,
    /// Global `local_val_id` of `first_val` (`= index * block_size`).
    pub first_vid: u32,
    pub val_count: u32,
    pub offset: u64,
    pub len: u32,
}

impl KeyMeta {
    pub fn is_blocked(&self) -> bool {
        self.key_flags == KEY_FLAG_BLOCKED
    }

    /// Values per mini-block: at most `MAX_MINI_BLOCKS_PER_KEY` blocks, at least `DICT_MINI_BLOCK_MIN` values.
    pub fn block_size(&self) -> u32 {
        mini_block_size(self.cardinality)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TailMeta {
    pub series_chunk_idx_offset: u64,
    pub metrics: Vec<MetricMeta>,
    pub keys: Vec<KeyMeta>,
    /// Stored lengths of each `ChunkDir` page, in page order.
    pub dir_pages: Vec<ChunkDirPageMeta>,
}

impl TailMeta {
    /// Returns zstd-compressed bytes (payload + inner crc32c).
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut b = Vec::new();
        b.extend_from_slice(&self.series_chunk_idx_offset.to_le_bytes());
        b.extend_from_slice(&(self.metrics.len() as u32).to_le_bytes());
        for m in &self.metrics {
            put_str(&mut b, &m.name);
            put_str(&mut b, &m.unit);
            b.extend_from_slice(&[m.kind as u8, m.temporality as u8, m.is_monotonic as u8]);
            b.extend_from_slice(&m.first_sid.to_le_bytes());
            b.extend_from_slice(&m.series_count.to_le_bytes());
            b.extend_from_slice(&m.min_ts.to_le_bytes());
            b.extend_from_slice(&m.max_ts.to_le_bytes());
        }
        b.extend_from_slice(&(self.keys.len() as u32).to_le_bytes());
        for k in &self.keys {
            b.push(k.key.scope as u8);
            put_str(&mut b, &k.key.name);
            b.push(k.key_flags);
            b.extend_from_slice(&k.cardinality.to_le_bytes());
            for (off, len) in [(k.inv_offset, k.inv_len), (k.dict_offset, k.dict_len), (k.fwd_offset, k.fwd_len)] {
                b.extend_from_slice(&off.to_le_bytes());
                b.extend_from_slice(&len.to_le_bytes());
            }
            b.extend_from_slice(&(k.mini_blocks.len() as u32).to_le_bytes());
            for mb in &k.mini_blocks {
                put_str(&mut b, &mb.first_val);
                put_str(&mut b, &mb.last_val);
                b.extend_from_slice(&mb.first_vid.to_le_bytes());
                b.extend_from_slice(&mb.val_count.to_le_bytes());
                b.extend_from_slice(&mb.offset.to_le_bytes());
                b.extend_from_slice(&mb.len.to_le_bytes());
            }
        }
        b.extend_from_slice(&(self.dir_pages.len() as u32).to_le_bytes());
        for p in &self.dir_pages {
            b.extend_from_slice(&p.meta_len.to_le_bytes());
            b.extend_from_slice(&p.rollups_len.to_le_bytes());
        }
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        Ok(zstd::bulk::compress(&b, ZSTD_LEVEL)?)
    }

    pub fn decode(stored: &[u8]) -> Result<Self> {
        let b = zstd_decompress(stored, "tail meta")?;
        if b.len() < 4 {
            return corrupt("tail meta too short");
        }
        let (payload, crc) = b.split_at(b.len() - 4);
        if crc32c::crc32c(payload) != u32::from_le_bytes(crc.try_into().unwrap()) {
            return Err(TmbError::ChecksumMismatch("tail meta"));
        }
        let mut c = Cur::new(payload);
        let series_chunk_idx_offset = c.u64()?;
        let n = c.u32()?;
        let mut metrics = Vec::with_capacity(n.min(1 << 16) as usize);
        for _ in 0..n {
            metrics.push(MetricMeta {
                name: c.string()?,
                unit: c.string()?,
                kind: MetricKind::from_u8(c.u8()?)?,
                temporality: Temporality::from_u8(c.u8()?)?,
                is_monotonic: c.u8()? != 0,
                first_sid: c.u32()?,
                series_count: c.u32()?,
                min_ts: c.i64()?,
                max_ts: c.i64()?,
            });
        }
        let n = c.u32()?;
        let mut keys = Vec::with_capacity(n.min(1 << 16) as usize);
        for _ in 0..n {
            let scope = AttrScope::from_u8(c.u8()?)?;
            let key = AttrKey::new(scope, c.string()?);
            let key_flags = c.u8()?;
            if key_flags != KEY_FLAG_MONOLITHIC && key_flags != KEY_FLAG_BLOCKED {
                return corrupt(format!("bad key flags {key_flags}"));
            }
            let cardinality = c.u32()?;
            let mut key_meta = KeyMeta {
                key,
                cardinality,
                key_flags,
                inv_offset: c.u64()?,
                inv_len: c.u32()?,
                dict_offset: c.u64()?,
                dict_len: c.u32()?,
                fwd_offset: c.u64()?,
                fwd_len: c.u32()?,
                mini_blocks: Vec::new(),
            };
            let m = c.u32()?;
            for _ in 0..m {
                key_meta.mini_blocks.push(MiniBlockMeta {
                    first_val: c.string()?,
                    last_val: c.string()?,
                    first_vid: c.u32()?,
                    val_count: c.u32()?,
                    offset: c.u64()?,
                    len: c.u32()?,
                });
            }
            keys.push(key_meta);
        }
        let n = c.u32()?;
        let mut dir_pages = Vec::with_capacity(n.min(1 << 20) as usize);
        for _ in 0..n {
            dir_pages.push(ChunkDirPageMeta { meta_len: c.u32()?, rollups_len: c.u32()? });
        }
        if c.pos != payload.len() {
            return corrupt("trailing bytes in tail meta");
        }
        let sorted = metrics.windows(2).all(|w| w[0].name < w[1].name) && keys.windows(2).all(|w| w[0].key < w[1].key);
        if !sorted {
            return corrupt("tail meta not sorted");
        }
        Ok(Self { series_chunk_idx_offset, metrics, keys, dir_pages })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir_entry(offset: &mut u64, sid: u32, data_len: u32, samples: u16) -> ChunkDirEntry {
        let e = ChunkDirEntry {
            data_offset: *offset,
            data_len,
            sample_count: samples,
            codec: CODEC_GORILLA,
            flags: 0,
            min_ts: 1000 + *offset as i64,
            max_ts: 2000 + *offset as i64,
            min_val: f64::NAN,
            max_val: f64::NAN,
            sum_val: f64::NAN,
            data_crc32c: 0x1234_5678 ^ *offset as u32,
            series_id: sid,
        };
        *offset += data_len as u64;
        e
    }

    /// `(series_id, data_len, sample_count)` -> entries with contiguous offsets.
    fn entries(spec: &[(u32, u32, u16)]) -> Vec<ChunkDirEntry> {
        let mut off = 100u64;
        spec.iter().map(|&(sid, len, n)| dir_entry(&mut off, sid, len, n)).collect()
    }

    #[test]
    fn footer_round_trip_and_layout() {
        let f = Footer {
            flags: FLAG_ONE_CHUNK_PER_SERIES,
            num_series: 3,
            num_chunks: 3,
            min_ts: -5,
            max_ts: 99,
            series_hashes_offset: 100,
            chunk_dir_offset: 124,
            tail_meta_offset: 316,
            tail_meta_len: 40,
        };
        let b = f.encode();
        assert_eq!(&b[0..4], b"TMB\0");
        assert_eq!(u16::from_le_bytes([b[4], b[5]]), VERSION);
        assert_eq!(u64::from_le_bytes(b[48..56].try_into().unwrap()), 316);
        assert_eq!(Footer::decode(&b).unwrap(), f);
        assert_eq!(f.file_len(), 316 + 40 + 64);
        let mut bad = b;
        bad[20] ^= 1;
        assert!(matches!(Footer::decode(&bad), Err(TmbError::ChecksumMismatch("footer"))));
    }

    #[test]
    fn chunk_entry_is_64_bytes() {
        let e = ChunkDirEntry {
            data_offset: 7,
            data_len: 9,
            sample_count: 1024,
            codec: CODEC_GORILLA,
            flags: CHUNK_FLAG_ZSTD,
            min_ts: 1,
            max_ts: 2,
            min_val: f64::NAN,
            max_val: -0.0,
            sum_val: 3.5,
            data_crc32c: 0xdead_beef,
            series_id: 42,
        };
        let mut b = Vec::new();
        e.encode_into(&mut b);
        assert_eq!(b.len(), CHUNK_DIR_ENTRY_LEN);
        assert_eq!(b[14], 0x11);
        assert_eq!(u32::from_le_bytes(b[60..64].try_into().unwrap()), 42);
        let d = ChunkDirEntry::decode(&b).unwrap();
        assert_eq!(d.min_val.to_bits(), f64::NAN.to_bits());
        assert_eq!(d.max_val.to_bits(), (-0.0f64).to_bits());
        assert_eq!(d.series_id, 42);
    }

    #[test]
    fn chunk_entry_accepts_the_wide_cap_and_the_decimal_codec() {
        let mut e = ChunkDirEntry {
            data_offset: 0,
            data_len: 100,
            sample_count: MAX_CHUNK_SAMPLES_CAP as u16,
            codec: CODEC_VM_DECIMAL,
            flags: 0,
            min_ts: 0,
            max_ts: 1,
            min_val: 0.0,
            max_val: 1.0,
            sum_val: 1.0,
            data_crc32c: 7,
            series_id: 0,
        };
        let mut b = Vec::new();
        e.encode_into(&mut b);
        assert_eq!(ChunkDirEntry::decode(&b).unwrap().codec, CODEC_VM_DECIMAL);
        e.sample_count += 1;
        let mut b = Vec::new();
        e.encode_into(&mut b);
        assert!(ChunkDirEntry::decode(&b).is_err(), "over the cap");
    }

    /// Same fields except the three rollups, which `meta_p` leaves as NaN. Compares encoded bytes
    /// because `PartialEq` on `ChunkDirEntry` is false for equal-bit NaN rollups.
    fn assert_same_dir(a: &ChunkDirEntry, b: &ChunkDirEntry) {
        let (mut x, mut y) = (Vec::new(), Vec::new());
        a.encode_into(&mut x);
        b.encode_into(&mut y);
        assert_eq!(x, y);
    }

    #[test]
    fn chunk_dir_page_round_trip() {
        // Single chunk, partial page with a multi-chunk series (sid delta == 0), and a full page.
        for spec in [
            vec![(0u32, 40u32, 1u16)],
            vec![(0, 40, 1), (0, 50, 1), (1, 60, 900), (7, 70, 24), (7, 30, 2), (8, 10, 1)],
            (0..CHUNK_DIR_PAGE_SIZE).map(|i| (i as u32 / 2, 40 + i as u32, if i % 3 == 0 { 512 } else { 1 })).collect(),
        ] {
            let entries = entries(&spec);
            let (meta, rollups) = encode_chunk_dir_page(&entries).unwrap();
            let decoded = decode_chunk_dir_page(&meta, entries.len()).unwrap();
            assert_eq!(decoded.len(), entries.len());
            for (a, b) in entries.iter().zip(&decoded) {
                assert_same_dir(a, b);
            }
            if entries.iter().all(|e| e.sample_count == 1) {
                assert!(rollups.is_empty());
            } else {
                assert!(!rollups.is_empty());
            }
        }
    }

    #[test]
    fn chunk_dir_rollups_round_trip_bit_exact() {
        let mut off = 0u64;
        let mut e = |min: f64, max: f64, sum: f64| {
            let mut x = dir_entry(&mut off, 0, 50, 4);
            (x.min_val, x.max_val, x.sum_val) = (min, max, sum);
            x
        };
        let vals =
            [e(1.5, 2.5, 7.75), e(-0.0, 0.0, -0.0), e(f64::NAN, f64::NEG_INFINITY, f64::MIN), e(-3.0, -3.0, -9.0)];
        let (meta, rollups) = encode_chunk_dir_page(&vals).unwrap();
        assert!(!rollups.is_empty());
        let got = decode_chunk_rollups(&rollups, vals.len()).unwrap();
        let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        let want: Vec<f64> = vals.iter().flat_map(|e| [e.min_val, e.max_val, e.sum_val]).collect();
        assert_eq!(bits(&got.iter().flat_map(|(a, b, c)| [*a, *b, *c]).collect::<Vec<_>>()), bits(&want));
        assert!(decode_chunk_dir_page(&meta, vals.len()).unwrap()[0].min_val.is_nan());
    }

    #[test]
    fn chunk_dir_page_corruption_and_bad_counts() {
        let entries = entries(&[(0, 40, 1), (0, 50, 4), (1, 60, 1)]);
        let (meta, rollups) = encode_chunk_dir_page(&entries).unwrap();

        // Recompress a tampered payload so zstd succeeds but the inner CRC fails.
        let tamper = |stored: &[u8], what: &'static str| {
            let mut raw = zstd::stream::decode_all(stored).unwrap();
            raw[20] ^= 0x01;
            let z = zstd::bulk::compress(&raw, ZSTD_LEVEL).unwrap();
            let err = if what == "chunk dir page" {
                decode_chunk_dir_page(&z, entries.len()).unwrap_err()
            } else {
                decode_chunk_rollups(&z, entries.len()).unwrap_err()
            };
            assert!(matches!(err, TmbError::ChecksumMismatch(w) if w == what), "{err}");
        };
        tamper(&meta, "chunk dir page");
        tamper(&rollups, "chunk rollups");

        assert!(decode_chunk_dir_page(&meta, entries.len() + 1).is_err());
        assert!(decode_chunk_rollups(&rollups, entries.len() - 1).is_err());
        assert!(encode_chunk_dir_page(&[]).is_err());
        let too_big: Vec<_> = (0..=CHUNK_DIR_PAGE_SIZE).map(|i| dir_entry(&mut 0u64, i as u32, 1, 1)).collect();
        assert!(encode_chunk_dir_page(&too_big).is_err());
    }

    /// A 50,000-chunk columnar `ChunkDir` must compress below 10 stored bytes per chunk
    /// (v2 stored 64 uncompressed bytes per chunk).
    #[test]
    fn chunk_dir_pages_compress_below_10_bytes_per_chunk() {
        let mut lcg = 42u64;
        let mut rnd = move |n: u64| {
            lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (lcg >> 33) % n
        };
        const N: usize = 50_000;
        const T0: i64 = 1_700_000_000_000_000_000;
        const STEP: i64 = 15_000_000_000;
        let mut off = 0u64;
        let entries: Vec<ChunkDirEntry> = (0..N as u32)
            .map(|i| {
                let samples = if rnd(4) == 0 { 60 } else { 1 };
                let len = 40 + rnd(80) as u32;
                let min_ts = T0 + i as i64 * STEP;
                let e = ChunkDirEntry {
                    data_offset: off,
                    data_len: len,
                    sample_count: samples as u16,
                    codec: CODEC_GORILLA,
                    flags: if rnd(2) == 0 { CHUNK_FLAG_ZSTD } else { 0 },
                    min_ts,
                    max_ts: min_ts + (samples as i64 - 1) * STEP,
                    min_val: f64::NAN,
                    max_val: f64::NAN,
                    sum_val: f64::NAN,
                    data_crc32c: rnd(u64::from(u32::MAX)) as u32,
                    series_id: i,
                };
                off += len as u64;
                e
            })
            .collect();
        let meta_bytes: usize =
            entries.chunks(CHUNK_DIR_PAGE_SIZE).map(|p| encode_chunk_dir_page(p).unwrap().0.len()).sum();
        let per_chunk = meta_bytes as f64 / N as f64;
        println!("50,000-chunk ChunkDir: {meta_bytes} B meta, {per_chunk:.2} B/chunk (64 B/chunk uncompressed)");
        assert!(meta_bytes < N * 10, "{per_chunk:.2} B/chunk");
    }
}
