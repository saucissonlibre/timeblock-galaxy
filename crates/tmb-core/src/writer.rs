//! Single-file `.tmb` block writer.
//!
//! `BlockBuilder` interns metrics, attribute keys and attribute values, and compresses each
//! univariate chunk as soon as it is complete: a 2.4M-series block then costs a compact pair
//! arena plus the compressed payload instead of ~26 heap `String`s and 4 bytes-per-sample of
//! raw datapoints per series.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::ops::Range;

use object_store::path::Path;
use object_store::{ObjectStore, PutOptions, PutPayload};
use xxhash_rust::xxh3::xxh3_64;

use crate::codec::{
    decode_timestamps, decode_values, decode_vm_decimal, encode_exp_histogram_chunk, encode_histogram_chunk,
    encode_univariate_candidates,
};
use crate::error::{Result, TmbError};
use crate::format::*;
use crate::index::{build_blocked_key_payloads, build_key_payloads, key_cardinality};
use crate::model::{
    AttrKey, AttrScope, ExpBuckets, ExpHistogramSample, HistogramSample, MetricKind, Sample, SeriesDescriptor,
    Temporality,
};

/// End of a collision chain.
const NIL: u32 = u32::MAX;

/// Deduplicated attribute-value arena: value `id` is `bytes[off..off + len]`.
#[derive(Default)]
struct ValueArena {
    bytes: Vec<u8>,
    /// `(offset, len)` per value id.
    spans: Vec<(u32, u32)>,
    /// xxh3 of the value bytes -> newest id with that hash.
    heads: HashMap<u64, u32>,
    /// Collision chain: the id sharing this one's hash, or [`NIL`].
    next: Vec<u32>,
}

impl ValueArena {
    fn get(&self, id: u32) -> &str {
        let (off, len) = self.spans[id as usize];
        // Only interned from `&str`, so the bytes are valid UTF-8.
        std::str::from_utf8(&self.bytes[off as usize..][..len as usize]).expect("interned utf-8")
    }

    fn intern(&mut self, v: &str) -> u32 {
        let hash = xxh3_64(v.as_bytes());
        let mut cur = self.heads.get(&hash).copied().unwrap_or(NIL);
        while cur != NIL {
            if self.get(cur) == v {
                return cur;
            }
            cur = self.next[cur as usize];
        }
        let id = self.spans.len() as u32;
        let off = self.bytes.len() as u32;
        self.bytes.extend_from_slice(v.as_bytes());
        self.spans.push((off, v.len() as u32));
        self.next.push(self.heads.insert(hash, id).unwrap_or(NIL));
        id
    }
}

/// Interned metric metadata: one record per distinct `metric_name`.
struct MetricRec {
    name: String,
    unit: String,
    kind: MetricKind,
    temporality: Temporality,
    is_monotonic: bool,
}

/// One stored univariate chunk; its bytes live in `BlockBuilder::chunk_data`.
#[derive(Clone, Copy)]
struct ChunkStub {
    /// Offset into `BlockBuilder::chunk_data`.
    buf_off: u32,
    data_len: u32,
    sample_count: u16,
    codec: u8,
    flags: u8,
    min_ts: i64,
    max_ts: i64,
    min_val: f64,
    max_val: f64,
    sum_val: f64,
    data_crc32c: u32,
}

/// Per-series datapoints. Univariate series live compressed; histogram datapoints are far
/// heavier, so they stay materialized until `finish`.
enum Payload {
    Uni,
    Hist(Vec<HistogramSample>),
    Exp(Vec<ExpHistogramSample>),
}

struct SeriesRec {
    /// Index into `BlockBuilder::metrics`.
    metric: u32,
    /// `(key id, value id)` pairs at `attr_pairs[attrs_off..attrs_off + n_attrs]`, key-sorted.
    attrs_off: u32,
    n_attrs: u32,
    hash: u64,
    /// Univariate chunks at `chunks[chunk_off..chunk_off + n_chunks]`.
    chunk_off: u32,
    n_chunks: u32,
    payload: Payload,
}

impl SeriesRec {
    fn pairs<'a>(&self, attr_pairs: &'a [(u32, u32)]) -> &'a [(u32, u32)] {
        &attr_pairs[self.attrs_off as usize..][..self.n_attrs as usize]
    }
}

/// Section-3 accumulator: full pages are encoded as they fill, keeping all `meta_p` blobs
/// contiguous and all `rollups_p` blobs after them.
#[derive(Default)]
struct DirPages {
    page: Vec<ChunkDirEntry>,
    meta: Vec<u8>,
    rollups: Vec<u8>,
    pages: Vec<ChunkDirPageMeta>,
}

impl DirPages {
    fn push(&mut self, e: ChunkDirEntry) -> Result<()> {
        self.page.push(e);
        if self.page.len() == CHUNK_DIR_PAGE_SIZE {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.page.is_empty() {
            return Ok(());
        }
        let (meta, rollups) = encode_chunk_dir_page(&self.page)?;
        self.pages.push(ChunkDirPageMeta { meta_len: meta.len() as u32, rollups_len: rollups.len() as u32 });
        self.meta.extend_from_slice(&meta);
        self.rollups.extend_from_slice(&rollups);
        self.page.clear();
        Ok(())
    }
}

/// Accumulates series in memory, then lays out Sections 0-6 in `finish`.
pub struct BlockBuilder {
    metrics: Vec<MetricRec>,
    metric_ids: HashMap<String, u32>,
    /// Attribute keys in interning order; sorted into `(scope, name)` order at `finish`.
    keys: Vec<AttrKey>,
    key_ids: HashMap<AttrKey, u32>,
    values: ValueArena,
    attr_pairs: Vec<(u32, u32)>,
    series: Vec<SeriesRec>,
    /// `series_hash` -> newest series index; collisions walk `hash_next`.
    series_heads: HashMap<u64, u32>,
    hash_next: Vec<u32>,
    chunk_data: Vec<u8>,
    chunks: Vec<ChunkStub>,
    /// Reused zstd context: one fresh context per chunk dominated write time.
    compressor: Option<zstd::bulk::Compressor<'static>>,
    /// Encode scratch, reused across `add` calls.
    samples: Vec<Sample>,
    pairs: Vec<(u32, u32)>,
    tmp_ts: Vec<i64>,
    tmp_vals: Vec<f64>,
    /// Univariate samples per chunk; compacted blocks raise it to trade chunk granularity for size.
    max_samples_per_chunk: usize,
}

impl Default for BlockBuilder {
    fn default() -> Self {
        Self {
            metrics: Vec::new(),
            metric_ids: HashMap::new(),
            keys: Vec::new(),
            key_ids: HashMap::new(),
            values: ValueArena::default(),
            attr_pairs: Vec::new(),
            series: Vec::new(),
            series_heads: HashMap::new(),
            hash_next: Vec::new(),
            chunk_data: Vec::new(),
            chunks: Vec::new(),
            compressor: None,
            samples: Vec::new(),
            pairs: Vec::new(),
            tmp_ts: Vec::new(),
            tmp_vals: Vec::new(),
            max_samples_per_chunk: MAX_SAMPLES_PER_CHUNK,
        }
    }
}

impl BlockBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Samples per univariate chunk, clamped to `1..=MAX_CHUNK_SAMPLES_CAP`.
    pub fn with_max_samples_per_chunk(mut self, cap: usize) -> Self {
        self.max_samples_per_chunk = cap.clamp(1, MAX_CHUNK_SAMPLES_CAP);
        self
    }

    /// Append samples for a series (may be called repeatedly for the same series).
    pub fn add(&mut self, desc: &SeriesDescriptor, samples: &[Sample]) -> Result<()> {
        if desc.kind.is_histogram() {
            return Err(TmbError::MetricKindMismatch(format!(
                "metric {:?}: use add_histograms/add_exp_histograms for kind {:?}",
                desc.metric_name, desc.kind
            )));
        }
        let metric = self.metric_id(desc)?;
        if samples.is_empty() {
            return Ok(());
        }
        let idx = self.series_index(desc, metric, Payload::Uni)?;
        self.add_uni(idx, samples)
    }

    /// Append explicit-bucket histogram datapoints for a series of kind `MetricKind::Histogram`.
    pub fn add_histograms(&mut self, desc: &SeriesDescriptor, samples: &[HistogramSample]) -> Result<()> {
        if desc.kind != MetricKind::Histogram {
            return Err(TmbError::MetricKindMismatch(format!(
                "add_histograms: metric {:?} has kind {:?}",
                desc.metric_name, desc.kind
            )));
        }
        let metric = self.metric_id(desc)?;
        for s in samples {
            s.validate()?;
        }
        if samples.is_empty() {
            return Ok(());
        }
        let idx = self.series_index(desc, metric, Payload::Hist(Vec::new()))?;
        match &mut self.series[idx as usize].payload {
            Payload::Hist(v) => v.extend_from_slice(samples),
            _ => return Err(TmbError::MetricKindMismatch(desc.metric_name.clone())),
        }
        Ok(())
    }

    /// Append exponential histogram datapoints for a series of kind
    /// `MetricKind::ExponentialHistogram`.
    pub fn add_exp_histograms(&mut self, desc: &SeriesDescriptor, samples: &[ExpHistogramSample]) -> Result<()> {
        if desc.kind != MetricKind::ExponentialHistogram {
            return Err(TmbError::MetricKindMismatch(format!(
                "add_exp_histograms: metric {:?} has kind {:?}",
                desc.metric_name, desc.kind
            )));
        }
        let metric = self.metric_id(desc)?;
        for s in samples {
            s.validate()?;
        }
        if samples.is_empty() {
            return Ok(());
        }
        let idx = self.series_index(desc, metric, Payload::Exp(Vec::new()))?;
        match &mut self.series[idx as usize].payload {
            Payload::Exp(v) => v.extend_from_slice(samples),
            _ => return Err(TmbError::MetricKindMismatch(desc.metric_name.clone())),
        }
        Ok(())
    }

    /// Intern `desc.metric_name`, rejecting conflicting metadata for an existing metric.
    fn metric_id(&mut self, desc: &SeriesDescriptor) -> Result<u32> {
        if let Some(&id) = self.metric_ids.get(&desc.metric_name) {
            let m = &self.metrics[id as usize];
            if m.unit != desc.unit
                || m.kind != desc.kind
                || m.temporality != desc.temporality
                || m.is_monotonic != desc.is_monotonic
            {
                return Err(TmbError::ConflictingMetricMeta(desc.metric_name.clone()));
            }
            return Ok(id);
        }
        let id = self.metrics.len() as u32;
        self.metrics.push(MetricRec {
            name: desc.metric_name.clone(),
            unit: desc.unit.clone(),
            kind: desc.kind,
            temporality: desc.temporality,
            is_monotonic: desc.is_monotonic,
        });
        self.metric_ids.insert(desc.metric_name.clone(), id);
        Ok(id)
    }

    fn key_id(&mut self, k: &AttrKey) -> u32 {
        if let Some(&id) = self.key_ids.get(k) {
            return id;
        }
        let id = self.keys.len() as u32;
        self.keys.push(k.clone());
        self.key_ids.insert(k.clone(), id);
        id
    }

    /// Interns `desc.attrs` into `self.pairs` in canonical `(scope, name)` order.
    fn intern_attrs(&mut self, desc: &SeriesDescriptor) {
        self.pairs.clear();
        for (k, v) in &desc.attrs {
            let kid = self.key_id(k);
            let vid = self.values.intern(v);
            self.pairs.push((kid, vid));
        }
        // Key ids follow interning order, not `(scope, name)` order: sort so equal attribute
        // sets always compare equal.
        let keys = &self.keys;
        self.pairs.sort_unstable_by(|a, b| keys[a.0 as usize].cmp(&keys[b.0 as usize]));
    }

    /// Series index of `desc`, inserting it when new. Candidates share `series_hash`, and the
    /// collision chain confirms `(metric, attr pairs)` so a hash hit is never assumed equal.
    fn series_index(&mut self, desc: &SeriesDescriptor, metric: u32, payload: Payload) -> Result<u32> {
        let hash = desc.series_hash();
        self.intern_attrs(desc);
        let mut cur = self.series_heads.get(&hash).copied().unwrap_or(NIL);
        while cur != NIL {
            let s = &self.series[cur as usize];
            if s.metric == metric && s.pairs(&self.attr_pairs) == self.pairs.as_slice() {
                return Ok(cur);
            }
            cur = self.hash_next[cur as usize];
        }
        let id = self.series.len() as u32;
        let attrs_off = self.attr_pairs.len() as u32;
        let n_attrs = self.pairs.len() as u32;
        self.attr_pairs.extend_from_slice(&self.pairs);
        let prev = self.series_heads.insert(hash, id).unwrap_or(NIL);
        self.hash_next.push(prev);
        self.series.push(SeriesRec {
            metric,
            attrs_off,
            n_attrs,
            hash,
            chunk_off: self.chunks.len() as u32,
            n_chunks: 0,
            payload,
        });
        Ok(id)
    }

    /// Appends univariate datapoints. The first `add` for a series encodes straight into
    /// `chunk_data`; a repeat decodes the series' own chunks, merges, re-sorts and re-encodes.
    fn add_uni(&mut self, idx: u32, more: &[Sample]) -> Result<()> {
        let mut samples = std::mem::take(&mut self.samples);
        samples.clear();
        let rec = &self.series[idx as usize];
        let (off, n) = (rec.chunk_off as usize, rec.n_chunks as usize);
        if n > 0 {
            self.decode_chunks(off..off + n, &mut samples)?;
            // Rewind the arenas when this series still owns their tail. Otherwise its old chunks
            // stay behind, unreferenced and never serialized.
            // shortcut: a repeated `add` for a non-tail series leaks its previous chunk bytes,
            // upgrade if bulk out-of-order `add` calls ever dominate a block.
            if off + n == self.chunks.len() {
                let end = self.chunks[off].buf_off as usize;
                self.chunk_data.truncate(end);
                self.chunks.truncate(off);
            }
        }
        samples.extend_from_slice(more);
        // Stable, matching the single sort this used to do over every accumulated sample.
        samples.sort_by_key(|s| s.timestamp_ns);
        let cap = self.max_samples_per_chunk;
        let n_chunks = samples.len().div_ceil(cap) as u32;
        let chunk_off = self.chunks.len() as u32;
        for chunk in samples.chunks(cap) {
            self.store_uni_chunk(chunk)?;
        }
        let rec = &mut self.series[idx as usize];
        rec.chunk_off = chunk_off;
        rec.n_chunks = n_chunks;
        self.samples = samples;
        Ok(())
    }

    /// Encodes and stores one time-sorted univariate chunk.
    fn store_uni_chunk(&mut self, chunk: &[Sample]) -> Result<()> {
        let mut ts = std::mem::take(&mut self.tmp_ts);
        let mut vals = std::mem::take(&mut self.tmp_vals);
        ts.clear();
        vals.clear();
        ts.extend(chunk.iter().map(|s| s.timestamp_ns));
        vals.extend(chunk.iter().map(|s| s.value));

        let mut comp = self.compressor.take();
        let mut z = Vec::new();
        // Smallest stored candidate wins: a v4 chunk is never larger than v3's `0x11`.
        let mut best: Option<(u8, Vec<u8>, u8)> = None;
        for (codec, raw) in encode_univariate_candidates(&ts, &vals) {
            compress_zstd(&mut comp, &raw, &mut z)?;
            let (stored, flags) = if z.len() + 16 < raw.len() { (&z[..], CHUNK_FLAG_ZSTD) } else { (&raw[..], 0) };
            if best.as_ref().is_none_or(|b| stored.len() < b.1.len()) {
                best = Some((codec, stored.to_vec(), flags));
            }
        }
        self.compressor = comp;
        let (codec, stored, flags) = best.expect("a univariate chunk always has one candidate");

        let finite = vals.iter().copied().filter(|v| !v.is_nan());
        let min_val = finite.clone().reduce(f64::min).unwrap_or(f64::NAN);
        let max_val = finite.reduce(f64::max).unwrap_or(f64::NAN);
        self.chunks.push(ChunkStub {
            buf_off: self.chunk_data.len() as u32,
            data_len: stored.len() as u32,
            sample_count: chunk.len() as u16,
            codec,
            flags,
            min_ts: ts[0],
            max_ts: ts[ts.len() - 1],
            min_val,
            max_val,
            sum_val: vals.iter().sum(),
            data_crc32c: crc32c::crc32c(&stored),
        });
        self.chunk_data.extend_from_slice(&stored);
        self.tmp_ts = ts;
        self.tmp_vals = vals;
        Ok(())
    }

    /// Decodes this series' own chunks back into `out` (the repeated-`add` path only).
    fn decode_chunks(&self, range: Range<usize>, out: &mut Vec<Sample>) -> Result<()> {
        for stub in &self.chunks[range] {
            let stored = &self.chunk_data[stub.buf_off as usize..][..stub.data_len as usize];
            let raw =
                if stub.flags & CHUNK_FLAG_ZSTD != 0 { zstd_decompress(stored, "chunk")? } else { stored.to_vec() };
            let n = stub.sample_count as usize;
            let (ts, vals) = match stub.codec {
                CODEC_GORILLA => {
                    let mut c = Cur::new(&raw);
                    let ts_len = c.u32()? as usize;
                    (decode_timestamps(c.take(ts_len)?, n)?, decode_values(&raw[4 + ts_len..], n)?)
                }
                CODEC_VM_DECIMAL => decode_vm_decimal(&raw, n)?,
                c => return Err(TmbError::Corrupt(format!("unexpected univariate codec {c:#x}"))),
            };
            out.extend(ts.into_iter().zip(vals).map(|(timestamp_ns, value)| Sample { timestamp_ns, value }));
        }
        Ok(())
    }

    /// Serialize the block.
    pub fn finish(self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.finish_to_writer(&mut out)?;
        Ok(out)
    }

    /// Serialize the block into `out`: Section 0 is streamed chunk by chunk from the builder's
    /// compressed arena, so no second copy of the payload is ever held.
    pub fn finish_to_writer<W: Write>(mut self, out: &mut W) -> Result<u64> {
        // Histogram datapoints are materialized until now, so sort them here; univariate chunks
        // were sorted and encoded on `add`.
        for s in &mut self.series {
            match &mut s.payload {
                Payload::Hist(v) => v.sort_by_key(|x| x.timestamp_ns),
                Payload::Exp(v) => v.sort_by_key(|x| x.timestamp_ns),
                Payload::Uni => {}
            }
        }
        let order = self.series_order();
        let mut written = 0u64;

        // Section 0: chunks in `(series_id, chunk_idx)` order, plus the Section-3 pages.
        let mut dir = DirPages::default();
        let mut chunk_idx: Vec<u32> = Vec::with_capacity(order.len() + 1);
        chunk_idx.push(0);
        let (mut min_ts, mut max_ts) = (i64::MAX, i64::MIN);
        let mut chunk_tmp: Vec<u8> = Vec::new();
        for (sid, &i) in order.iter().enumerate() {
            let rec = &self.series[i as usize];
            let mut entry = |e: ChunkDirEntry, dir: &mut DirPages| -> Result<()> {
                min_ts = min_ts.min(e.min_ts);
                max_ts = max_ts.max(e.max_ts);
                dir.push(e)
            };
            match &rec.payload {
                Payload::Uni => {
                    let (off, n) = (rec.chunk_off as usize, rec.n_chunks as usize);
                    for stub in &self.chunks[off..off + n] {
                        let start = stub.buf_off as usize;
                        let bytes = &self.chunk_data[start..start + stub.data_len as usize];
                        out.write_all(bytes)?;
                        let e = ChunkDirEntry {
                            data_offset: written,
                            data_len: stub.data_len,
                            sample_count: stub.sample_count,
                            codec: stub.codec,
                            flags: stub.flags,
                            min_ts: stub.min_ts,
                            max_ts: stub.max_ts,
                            min_val: stub.min_val,
                            max_val: stub.max_val,
                            sum_val: stub.sum_val,
                            data_crc32c: stub.data_crc32c,
                            series_id: sid as u32,
                        };
                        written += bytes.len() as u64;
                        entry(e, &mut dir)?;
                    }
                }
                Payload::Hist(v) => {
                    for chunk in v.chunks(MAX_HISTOGRAM_SAMPLES_PER_CHUNK) {
                        chunk_tmp.clear();
                        let mut e = write_chunk(&mut chunk_tmp, sid as u32, ChunkRef::Hist(chunk))?;
                        e.data_offset = written;
                        out.write_all(&chunk_tmp)?;
                        written += chunk_tmp.len() as u64;
                        entry(e, &mut dir)?;
                    }
                }
                Payload::Exp(v) => {
                    for chunk in v.chunks(MAX_HISTOGRAM_SAMPLES_PER_CHUNK) {
                        chunk_tmp.clear();
                        let mut e = write_chunk(&mut chunk_tmp, sid as u32, ChunkRef::Exp(chunk))?;
                        e.data_offset = written;
                        out.write_all(&chunk_tmp)?;
                        written += chunk_tmp.len() as u64;
                        entry(e, &mut dir)?;
                    }
                }
            }
            chunk_idx.push(chunk_idx[chunk_idx.len() - 1] + rec.n_chunks + hist_chunks(rec));
        }
        dir.flush()?;

        let num_series = order.len() as u32;
        let num_chunks = chunk_idx[chunk_idx.len() - 1];
        let one_chunk = num_chunks == num_series;

        // Section 1: series hashes.
        let series_hashes_offset = written;
        for &i in &order {
            out.write_all(&self.series[i as usize].hash.to_le_bytes())?;
        }
        written += num_series as u64 * 8;

        // Section 2: series chunk index (absent when every series has exactly one chunk).
        let mut series_chunk_idx_offset = 0;
        if !one_chunk {
            series_chunk_idx_offset = written;
            for i in &chunk_idx {
                out.write_all(&i.to_le_bytes())?;
            }
            written += chunk_idx.len() as u64 * 4;
        }

        // Section 3: chunk directory pages, all `meta_p` then all `rollups_p`.
        let chunk_dir_offset = written;
        out.write_all(&dir.meta)?;
        out.write_all(&dir.rollups)?;
        written += (dir.meta.len() + dir.rollups.len()) as u64;

        // Section 4: key column blocks, ordered by `(scope, name)`.
        let mut by_key: Vec<Vec<(u32, u32)>> = vec![Vec::new(); self.keys.len()];
        for (sid, &i) in order.iter().enumerate() {
            let rec = &self.series[i as usize];
            for &(k, v) in rec.pairs(&self.attr_pairs) {
                by_key[k as usize].push((sid as u32, v));
            }
        }
        let mut key_order: Vec<u32> = (0..self.keys.len() as u32).collect();
        key_order.sort_by(|a, b| self.keys[*a as usize].cmp(&self.keys[*b as usize]));
        let mut keys = Vec::with_capacity(key_order.len());
        for ki in key_order {
            let key = &self.keys[ki as usize];
            let ids = std::mem::take(&mut by_key[ki as usize]);
            let kv: Vec<(u32, &str)> = ids.iter().map(|&(sid, vid)| (sid, self.values.get(vid))).collect();
            let mut put = |raw: Vec<u8>| -> Result<(u64, u32)> {
                let z = zstd::bulk::compress(&raw, ZSTD_LEVEL)?;
                let off = written;
                out.write_all(&z)?;
                written += z.len() as u64;
                Ok((off, z.len() as u32))
            };
            let cardinality = key_cardinality(&kv);
            let mut meta = KeyMeta {
                key: key.clone(),
                cardinality,
                key_flags: KEY_FLAG_MONOLITHIC,
                inv_offset: 0,
                inv_len: 0,
                dict_offset: 0,
                dict_len: 0,
                fwd_offset: 0,
                fwd_len: 0,
                mini_blocks: Vec::new(),
            };
            if cardinality <= DICT_MINI_BLOCK_MIN {
                let (inv, dict, fwd) = build_key_payloads(&kv);
                (meta.inv_offset, meta.inv_len) = put(inv)?;
                (meta.dict_offset, meta.dict_len) = put(dict)?;
                (meta.fwd_offset, meta.fwd_len) = put(fwd)?;
            } else {
                // `[exists][mini_block_0..B-1][dict][fwd]`, each mini-block self-contained.
                let p = build_blocked_key_payloads(&kv);
                debug_assert_eq!(p.cardinality, cardinality);
                meta.key_flags = KEY_FLAG_BLOCKED;
                (meta.inv_offset, meta.inv_len) = put(p.exists)?;
                for mb in p.mini_blocks {
                    let (offset, len) = put(mb.bytes)?;
                    meta.mini_blocks.push(MiniBlockMeta {
                        first_val: mb.first_val,
                        last_val: mb.last_val,
                        first_vid: mb.first_vid,
                        val_count: mb.val_count,
                        offset,
                        len,
                    });
                }
                (meta.dict_offset, meta.dict_len) = put(p.dict)?;
                (meta.fwd_offset, meta.fwd_len) = put(p.fwd)?;
            }
            keys.push(meta);
        }

        // Section 5: TailMeta.
        let mut metrics: Vec<MetricMeta> = Vec::new();
        for (sid, &i) in order.iter().enumerate() {
            let rec = &self.series[i as usize];
            let m = &self.metrics[rec.metric as usize];
            let (lo, hi) = ts_range(rec, &self.chunks);
            match metrics.last_mut() {
                Some(last) if last.name == m.name => {
                    last.series_count += 1;
                    last.min_ts = last.min_ts.min(lo);
                    last.max_ts = last.max_ts.max(hi);
                }
                _ => metrics.push(MetricMeta {
                    name: m.name.clone(),
                    unit: m.unit.clone(),
                    kind: m.kind,
                    temporality: m.temporality,
                    is_monotonic: m.is_monotonic,
                    first_sid: sid as u32,
                    series_count: 1,
                    min_ts: lo,
                    max_ts: hi,
                }),
            }
        }
        let tail_meta_offset = written;
        let tail = TailMeta { series_chunk_idx_offset, metrics, keys, dir_pages: dir.pages }.encode()?;
        out.write_all(&tail)?;
        written += tail.len() as u64;

        // Section 6: Footer.
        let footer = Footer {
            flags: if one_chunk { FLAG_ONE_CHUNK_PER_SERIES } else { 0 },
            num_series,
            num_chunks,
            min_ts: if num_chunks == 0 { 0 } else { min_ts },
            max_ts: if num_chunks == 0 { 0 } else { max_ts },
            series_hashes_offset,
            chunk_dir_offset,
            tail_meta_offset,
            tail_meta_len: tail.len() as u32,
        };
        out.write_all(&footer.encode())?;
        Ok(written + FOOTER_LEN as u64)
    }

    /// `finish` and upload with a single PUT.
    pub async fn write(self, store: &dyn ObjectStore, path: &Path) -> Result<u64> {
        let bytes = self.finish()?;
        let len = bytes.len() as u64;
        store.put_opts(path, PutPayload::from(bytes), PutOptions::default()).await?;
        Ok(len)
    }

    /// Final `series_id` order: metrics by name (one contiguous range each), then per metric by
    /// dense/low-cardinality attributes first so series sharing `(cluster, namespace, service)`
    /// land in adjacent ids and their chunks coalesce into few S3 GETs.
    ///
    /// Each series sorts on one precomputed big-endian rank blob, so a comparison is a `memcmp`
    /// instead of 120 attribute lookups.
    fn series_order(&self) -> Vec<u32> {
        let mut by_metric: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
        for (i, s) in self.series.iter().enumerate() {
            by_metric.entry(self.metrics[s.metric as usize].name.as_str()).or_default().push(i as u32);
        }
        let mut order = Vec::with_capacity(self.series.len());
        for group in by_metric.values() {
            let n = group.len() as u32;
            let mut stats: HashMap<u32, (u32, HashSet<u32>)> = HashMap::new();
            for &i in group {
                let s = &self.series[i as usize];
                for &(k, v) in s.pairs(&self.attr_pairs) {
                    let e = stats.entry(k).or_default();
                    e.0 += 1;
                    e.1.insert(v);
                }
            }
            let mut keys: Vec<u32> = stats.keys().copied().collect();
            keys.sort_by_key(|&k| {
                let (present, values) = &stats[&k];
                let key = &self.keys[k as usize];
                (
                    *present * 2 < n,
                    scope_priority(key.scope),
                    values.len(),
                    std::cmp::Reverse(*present),
                    key.name.as_str(),
                )
            });
            // `local_val_id` ranks: distinct values in byte order, so the blob matches the
            // order a `BTreeMap<&str, _>` used to give.
            let ranks: Vec<HashMap<u32, u32>> = keys
                .iter()
                .map(|k| {
                    let mut values: Vec<u32> = stats[k].1.iter().copied().collect();
                    values.sort_unstable_by(|a, b| self.values.get(*a).cmp(self.values.get(*b)));
                    values.into_iter().enumerate().map(|(r, v)| (v, r as u32)).collect()
                })
                .collect();
            let pos_of: HashMap<u32, u32> = keys.iter().enumerate().map(|(p, &k)| (k, p as u32)).collect();
            let blob_len = keys.len() * 4 + 8;
            let mut keyed: Vec<(Vec<u8>, u32)> = group
                .iter()
                .map(|&i| {
                    let s = &self.series[i as usize];
                    // Absent (`None`) sorts last within its key.
                    let mut blob = vec![u8::MAX; blob_len];
                    for &(k, v) in s.pairs(&self.attr_pairs) {
                        if let Some(&p) = pos_of.get(&k) {
                            let r = ranks[p as usize][&v];
                            blob[p as usize * 4..][..4].copy_from_slice(&r.to_be_bytes());
                        }
                    }
                    blob[blob_len - 8..].copy_from_slice(&s.hash.to_be_bytes());
                    (blob, i)
                })
                .collect();
            keyed.sort_unstable();
            order.extend(keyed.into_iter().map(|(_, i)| i));
        }
        order
    }
}

/// Chunks held by a series' materialized histogram datapoints (0 for univariate series).
fn hist_chunks(rec: &SeriesRec) -> u32 {
    match &rec.payload {
        Payload::Uni => 0,
        Payload::Hist(v) => v.len().div_ceil(MAX_HISTOGRAM_SAMPLES_PER_CHUNK) as u32,
        Payload::Exp(v) => v.len().div_ceil(MAX_HISTOGRAM_SAMPLES_PER_CHUNK) as u32,
    }
}

/// `(min_ts, max_ts)` over a series' sorted datapoints.
fn ts_range(rec: &SeriesRec, chunks: &[ChunkStub]) -> (i64, i64) {
    match &rec.payload {
        Payload::Uni => {
            let (off, n) = (rec.chunk_off as usize, rec.n_chunks as usize);
            (chunks[off].min_ts, chunks[off + n - 1].max_ts)
        }
        Payload::Hist(v) => (v[0].timestamp_ns, v[v.len() - 1].timestamp_ns),
        Payload::Exp(v) => (v[0].timestamp_ns, v[v.len() - 1].timestamp_ns),
    }
}

/// `raw` compressed with the builder's reused zstd context (identical bytes to
/// `zstd::bulk::compress(raw, ZSTD_LEVEL)`, without a fresh context per chunk).
fn compress_zstd(comp: &mut Option<zstd::bulk::Compressor<'static>>, raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let c = match comp {
        Some(c) => c,
        None => comp.insert(zstd::bulk::Compressor::new(ZSTD_LEVEL)?),
    };
    out.clear();
    out.reserve(zstd::zstd_safe::compress_bound(raw.len()));
    let n = c.compress_to_buffer(raw, out)?;
    out.truncate(n);
    Ok(())
}

fn scope_priority(s: AttrScope) -> u8 {
    match s {
        AttrScope::Resource => 0,
        AttrScope::DataPoint => 1,
        AttrScope::Scope => 2,
    }
}

/// Borrow of one time-sorted chunk slice of a series payload.
enum ChunkRef<'a> {
    Hist(&'a [HistogramSample]),
    Exp(&'a [ExpHistogramSample]),
}

fn write_chunk(out: &mut Vec<u8>, series_id: u32, chunk: ChunkRef<'_>) -> Result<ChunkDirEntry> {
    match chunk {
        ChunkRef::Hist(chunk) => {
            let ts: Vec<i64> = chunk.iter().map(|s| s.timestamp_ns).collect();
            let start_ts: Vec<i64> = chunk.iter().map(|s| s.start_timestamp_ns).collect();
            let counts: Vec<u64> = chunk.iter().map(|s| s.count).collect();
            let sum: Vec<Option<f64>> = chunk.iter().map(|s| s.sum).collect();
            let min: Vec<Option<f64>> = chunk.iter().map(|s| s.min).collect();
            let max: Vec<Option<f64>> = chunk.iter().map(|s| s.max).collect();
            let bounds: Vec<&[f64]> = chunk.iter().map(|s| s.explicit_bounds.as_slice()).collect();
            let bc: Vec<&[u64]> = chunk.iter().map(|s| s.bucket_counts.as_slice()).collect();
            let raw = encode_histogram_chunk(&start_ts, &ts, &counts, &sum, &min, &max, &bounds, &bc);
            let stored = zstd::bulk::compress(&raw, ZSTD_LEVEL)?;
            let entry = ChunkDirEntry {
                data_offset: out.len() as u64,
                data_len: stored.len() as u32,
                sample_count: chunk.len() as u16,
                codec: CODEC_HISTOGRAM,
                // Histogram chunks always store zstd (spec 11.2).
                flags: CHUNK_FLAG_ZSTD,
                min_ts: ts[0],
                max_ts: ts[ts.len() - 1],
                min_val: rollup(min.iter().copied(), f64::min),
                max_val: rollup(max.iter().copied(), f64::max),
                // NaN (not 0) when no sample carries a sum, matching min/max rollups.
                sum_val: sum.iter().filter_map(|s| *s).reduce(|a, b| a + b).unwrap_or(f64::NAN),
                data_crc32c: crc32c::crc32c(&stored),
                series_id,
            };
            out.extend_from_slice(&stored);
            Ok(entry)
        }
        ChunkRef::Exp(chunk) => {
            let ts: Vec<i64> = chunk.iter().map(|s| s.timestamp_ns).collect();
            let start_ts: Vec<i64> = chunk.iter().map(|s| s.start_timestamp_ns).collect();
            let counts: Vec<u64> = chunk.iter().map(|s| s.count).collect();
            let zero_counts: Vec<u64> = chunk.iter().map(|s| s.zero_count).collect();
            let zero_thresholds: Vec<f64> = chunk.iter().map(|s| s.zero_threshold).collect();
            let scales: Vec<i32> = chunk.iter().map(|s| s.scale).collect();
            let sum: Vec<Option<f64>> = chunk.iter().map(|s| s.sum).collect();
            let min: Vec<Option<f64>> = chunk.iter().map(|s| s.min).collect();
            let max: Vec<Option<f64>> = chunk.iter().map(|s| s.max).collect();
            let pos: Vec<ExpBuckets> = chunk.iter().map(|s| s.positive.clone()).collect();
            let neg: Vec<ExpBuckets> = chunk.iter().map(|s| s.negative.clone()).collect();
            let raw = encode_exp_histogram_chunk(
                &start_ts,
                &ts,
                &counts,
                &zero_counts,
                &zero_thresholds,
                &scales,
                &sum,
                &min,
                &max,
                &pos,
                &neg,
            );
            let stored = zstd::bulk::compress(&raw, ZSTD_LEVEL)?;
            let entry = ChunkDirEntry {
                data_offset: out.len() as u64,
                data_len: stored.len() as u32,
                sample_count: chunk.len() as u16,
                codec: CODEC_EXP_HISTOGRAM,
                flags: CHUNK_FLAG_ZSTD,
                min_ts: ts[0],
                max_ts: ts[ts.len() - 1],
                min_val: rollup(min.iter().copied(), f64::min),
                max_val: rollup(max.iter().copied(), f64::max),
                // NaN (not 0) when no sample carries a sum, matching min/max rollups.
                sum_val: sum.iter().filter_map(|s| *s).reduce(|a, b| a + b).unwrap_or(f64::NAN),
                data_crc32c: crc32c::crc32c(&stored),
                series_id,
            };
            out.extend_from_slice(&stored);
            Ok(entry)
        }
    }
}

/// `(min, max, sum)` rollup over optional per-sample values; `NaN` when none present.
fn rollup(vals: impl Iterator<Item = Option<f64>>, pick: fn(f64, f64) -> f64) -> f64 {
    let mut iter = vals.flatten().peekable();
    if iter.peek().is_none() {
        return f64::NAN;
    }
    let mut agg = iter.next().unwrap();
    for v in iter {
        agg = pick(agg, v);
    }
    agg
}

#[cfg(test)]
mod tests {
    use super::*;

    fn desc(metric: &str, attrs: [(&str, &str); 1]) -> SeriesDescriptor {
        SeriesDescriptor {
            metric_name: metric.into(),
            unit: "1".into(),
            kind: MetricKind::Gauge,
            temporality: Temporality::Unspecified,
            is_monotonic: false,
            attrs: attrs.iter().map(|(k, v)| (AttrKey::new(AttrScope::Resource, *k), v.to_string())).collect(),
        }
    }

    fn one(ts: i64, value: f64) -> [Sample; 1] {
        [Sample { timestamp_ns: ts, value }]
    }

    /// A `series_hash` collision must walk the chain and compare `(metric, attrs)`, never merge
    /// two different series or lose a sample.
    #[test]
    fn series_hash_collisions_keep_series_apart() {
        let mut b = BlockBuilder::new();
        let a = desc("m", [("host", "a")]);
        let c = desc("m", [("host", "b")]);
        b.add(&a, &one(1, 1.0)).unwrap();
        b.add(&c, &one(1, 2.0)).unwrap();
        assert_eq!(b.series.len(), 2);

        // Forge the worst case: both series in one hash bucket, `c` first in the chain.
        b.series_heads.insert(a.series_hash(), 1);
        b.hash_next[1] = 0;
        b.hash_next[0] = NIL;

        // Same attributes as series 0: found through the chain, not duplicated.
        b.add(&a, &one(2, 3.0)).unwrap();
        assert_eq!(b.series.len(), 2);
        assert_eq!(b.series[0].n_chunks, 1, "re-encoded as one merged chunk");
        assert_eq!(b.series[1].n_chunks, 1, "the colliding series is untouched");
        let mut got = Vec::new();
        let s0 = &b.series[0];
        b.decode_chunks(s0.chunk_off as usize..(s0.chunk_off + s0.n_chunks) as usize, &mut got).unwrap();
        assert_eq!(got.iter().map(|s| (s.timestamp_ns, s.value)).collect::<Vec<_>>(), vec![(1, 1.0), (2, 3.0)]);

        // Same hash bucket, different attributes: a third series, not a bad merge.
        let d = desc("m", [("host", "d")]);
        b.series_heads.insert(d.series_hash(), 1);
        b.add(&d, &one(1, 4.0)).unwrap();
        assert_eq!(b.series.len(), 3);
        assert_eq!(b.series[2].pairs(&b.attr_pairs), b.pairs.as_slice());
        let total: u32 = b.series.iter().map(|s| s.n_chunks).sum();
        assert_eq!(total, 3);
    }
}
