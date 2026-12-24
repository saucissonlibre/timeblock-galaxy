//! Chroma `wal3`-style S3 WAL: immutable zstd+CRC32C fragments, a CAS `MANIFEST.json`, and a CAS
//! `cursor/compaction.json` that pins the fragments a flush has already captured in a block.
//!
//! One WAL per shard, so no two shards ever contend on the same manifest object:
//!
//! ```text
//! <prefix>/wal/shard=<s:02>/bucket=<seq/4096>/frag=<seq:016x>.wal   # one group commit, PutMode::Create
//! <prefix>/wal/shard=<s:02>/MANIFEST.json                          # { next_seq, fragments: [seq] }
//! <prefix>/wal/shard=<s:02>/cursor/compaction.json                 # { compacted_through_seq }
//! ```
//!
//! The manifest's `UpdateVersion` is cached inside the [`Wal`], so a steady-state [`Wal::append`]
//! is one fragment `Create` plus one manifest `If-Match` PUT and **zero** manifest GETs; only a
//! lost CAS (HTTP 412 `Precondition`, or an `AlreadyExists` on the fragment) costs a reload.

use std::sync::Arc;

use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize};
use tmb_core::{
    AttrKey, AttrScope, ExpBuckets, ExpHistogramSample, HistogramSample, MetricKind, Sample, SeriesDescriptor,
    Temporality,
};

use crate::compactor::{OwnedSeries, SeriesRef, SeriesSamples};
use crate::{Error, Result};

const FRAGMENT_MAGIC: [u8; 4] = *b"OTMW";
/// v2 carries full [`SeriesDescriptor`] metadata and Float / Histogram / ExponentialHistogram
/// datapoints (v1 only had label sets and float samples).
const FRAGMENT_VERSION: u16 = 2;
/// Transient: a fragment is written, read back once at most, and deleted by the cursor. Level 1
/// keeps the commit cheap; `.tmb` blocks keep zstd level 3.
const FRAGMENT_ZSTD_LEVEL: i32 = 1;
/// A group commit that loses the manifest CAS this often is not making progress.
const CAS_RETRIES: usize = 64;

/// `<prefix>/wal/shard=<s:02>`: the WAL root of one shard.
pub fn shard_root(prefix: &str, shard: usize) -> Path {
    Path::from(format!("{prefix}/wal/shard={shard:02}"))
}

/// `<prefix>/wal/shard=<s:02>/MANIFEST.json`: the fragments that still hold unflushed data.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    /// Next sequence number to hand out (sequences start at 1 so `0` means "nothing").
    pub next_seq: u64,
    pub fragments: Vec<u64>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self { next_seq: 1, fragments: Vec::new() }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Cursor {
    compacted_through_seq: u64,
}

pub struct Wal {
    store: Arc<dyn ObjectStore>,
    root: Path,
    manifest: Manifest,
    /// ETag of `MANIFEST.json` as this process last saw it: the precondition of every CAS PUT.
    manifest_version: Option<UpdateVersion>,
    /// ETag of `cursor/compaction.json`, cached the same way.
    cursor_version: Option<UpdateVersion>,
    compacted_through_seq: u64,
}

impl Wal {
    /// Load one shard's manifest and compaction cursor (both may be missing on a fresh prefix).
    pub async fn open(store: Arc<dyn ObjectStore>, prefix: &str, shard: usize) -> Result<Self> {
        let root = shard_root(prefix, shard);
        let (manifest, manifest_version) = match store.get(&Self::manifest_path(&root)).await {
            Ok(r) => {
                let version = version_of(&r.meta);
                (serde_json::from_slice(&r.bytes().await?)?, version)
            }
            Err(object_store::Error::NotFound { .. }) => (Manifest::default(), None),
            Err(e) => return Err(e.into()),
        };
        let mut wal = Self { store, root, manifest, manifest_version, cursor_version: None, compacted_through_seq: 0 };
        wal.compacted_through_seq = wal.load_cursor().await?;
        Ok(wal)
    }

    /// Fragment sequences a flush has not covered yet, ascending.
    pub fn replayable(&self) -> Vec<u64> {
        self.manifest.fragments.iter().copied().filter(|s| *s > self.compacted_through_seq).collect()
    }

    pub fn compacted_through_seq(&self) -> u64 {
        self.compacted_through_seq
    }

    pub fn fragment_count(&self) -> usize {
        self.manifest.fragments.len()
    }

    pub fn next_seq(&self) -> u64 {
        self.manifest.next_seq
    }

    pub fn fragment_path(root: &Path, seq: u64) -> Path {
        Path::from(format!("{root}/bucket={}/frag={seq:016x}.wal", seq / 4096))
    }

    fn manifest_path(root: &Path) -> Path {
        Path::from(format!("{root}/MANIFEST.json"))
    }

    fn cursor_path(root: &Path) -> Path {
        Path::from(format!("{root}/cursor/compaction.json"))
    }

    /// Write one immutable fragment and record it in the manifest. Returns its sequence number.
    ///
    /// Steady state is 1 fragment PUT + 1 manifest CAS PUT, no manifest GET: the cached
    /// [`UpdateVersion`] is the CAS precondition. A taken sequence is skipped; a lost CAS reloads.
    ///
    /// shortcut: a crash between the fragment PUT and the manifest CAS leaves an object no restart
    /// will replay (that batch was never acked) and nothing lists (no orphan GC yet). Its path is
    /// taken, so the next append steps over it.
    pub async fn append(&mut self, payload: Vec<u8>) -> Result<u64> {
        // A sequence whose fragment path already exists is not ours to use, whether another writer
        // took it or a crash left it behind: step past it rather than spinning on the same path.
        let mut floor = 0;
        for _ in 0..CAS_RETRIES {
            let seq = self.manifest.next_seq.max(floor);
            let path = Self::fragment_path(&self.root, seq);
            if !self.put_create(&path, payload.clone()).await? {
                floor = seq + 1;
                continue;
            }
            let mut next = self.manifest.clone();
            next.fragments.push(seq);
            next.next_seq = next.next_seq.max(seq + 1);
            next.fragments.sort_unstable();
            next.fragments.dedup();
            if self.put_manifest(&next).await? {
                return Ok(seq);
            }
            // The manifest moved on without us: drop the orphan and retry a fresh sequence.
            let _ = self.store.delete(&path).await;
            self.reload_manifest().await?;
            floor = self.manifest.next_seq;
        }
        Err(Error::Cas("WAL manifest retries exhausted".into()))
    }

    /// Read and verify one fragment.
    pub async fn load_fragment(&self, seq: u64) -> Result<Vec<OwnedSeries>> {
        let path = Self::fragment_path(&self.root, seq);
        let bytes = self.store.get(&path).await?.bytes().await?;
        decode_fragment(&bytes)
    }

    /// Advance the compaction cursor to `seq`, prune the manifest, and delete the fragment objects.
    ///
    /// Idempotent and monotonic: a crash between the three steps is healed by the next call (or by
    /// [`Wal::open`] + this on startup).
    pub async fn advance_cursor(&mut self, seq: u64) -> Result<()> {
        let seq = seq.max(self.compacted_through_seq);
        if seq > self.compacted_through_seq {
            for _ in 0..CAS_RETRIES {
                if self.put_cursor(seq).await? {
                    self.compacted_through_seq = seq;
                    break;
                }
                // Another writer got there first (or created the object): adopt the farther one.
                let current = self.load_cursor().await?;
                if current >= seq {
                    self.compacted_through_seq = current;
                    break;
                }
            }
            if self.compacted_through_seq < seq {
                return Err(Error::Cas("WAL cursor retries exhausted".into()));
            }
        }
        let compacted = self.compacted_through_seq;
        let stale: Vec<u64> = self.manifest.fragments.iter().copied().filter(|s| *s <= compacted).collect();
        if !stale.is_empty() {
            // The manifest is pruned before the objects are deleted, so a crash in between leaves
            // fragments nobody reads; the reverse order would leave a manifest pointing at nothing.
            self.update_manifest(|m| m.fragments.retain(|s| *s > compacted)).await?;
            for seq in stale {
                self.store.delete(&Self::fragment_path(&self.root, seq)).await?;
            }
        }
        Ok(())
    }

    async fn update_manifest(&mut self, f: impl Fn(&mut Manifest)) -> Result<()> {
        for _ in 0..CAS_RETRIES {
            let mut next = self.manifest.clone();
            f(&mut next);
            next.fragments.sort_unstable();
            next.fragments.dedup();
            if self.put_manifest(&next).await? {
                return Ok(());
            }
            self.reload_manifest().await?;
        }
        Err(Error::Cas("WAL manifest retries exhausted".into()))
    }

    async fn reload_manifest(&mut self) -> Result<()> {
        match self.store.get(&Self::manifest_path(&self.root)).await {
            Ok(r) => {
                self.manifest_version = version_of(&r.meta);
                self.manifest = serde_json::from_slice(&r.bytes().await?)?;
                Ok(())
            }
            Err(object_store::Error::NotFound { .. }) => {
                self.manifest = Manifest::default();
                self.manifest_version = None;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// CAS the manifest against the cached ETag; `false` on a lost CAS (the cache is dropped so the
    /// next attempt reads what beat it).
    async fn put_manifest(&mut self, manifest: &Manifest) -> Result<bool> {
        let body = serde_json::to_vec_pretty(manifest)?;
        let path = Self::manifest_path(&self.root);
        if !put_versioned(self.store.as_ref(), &path, body, &mut self.manifest_version).await? {
            return Ok(false);
        }
        self.manifest = manifest.clone();
        Ok(true)
    }

    async fn load_cursor(&mut self) -> Result<u64> {
        match self.store.get(&Self::cursor_path(&self.root)).await {
            Ok(r) => {
                let version = version_of(&r.meta);
                let cursor: Cursor = serde_json::from_slice(&r.bytes().await?)?;
                self.cursor_version = version;
                Ok(cursor.compacted_through_seq)
            }
            Err(object_store::Error::NotFound { .. }) => {
                self.cursor_version = None;
                Ok(0)
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn put_cursor(&mut self, seq: u64) -> Result<bool> {
        let body = serde_json::to_vec_pretty(&Cursor { compacted_through_seq: seq })?;
        let path = Self::cursor_path(&self.root);
        put_versioned(self.store.as_ref(), &path, body, &mut self.cursor_version).await
    }

    /// `true` when the object was created; `false` when the path already exists.
    async fn put_create(&self, path: &Path, payload: Vec<u8>) -> Result<bool> {
        match self
            .store
            .put_opts(path, payload.into(), PutOptions { mode: PutMode::Create, ..Default::default() })
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}

/// The CAS precondition a read gives us.
fn version_of(meta: &ObjectMeta) -> Option<UpdateVersion> {
    version_from(meta.e_tag.clone())
}

/// PUT `body` under `version` (`Create` when nothing was read yet), and take the new version the
/// store hands back so the next write needs no GET. `false` when the CAS was lost.
async fn put_versioned(
    store: &dyn ObjectStore,
    path: &Path,
    body: Vec<u8>,
    version: &mut Option<UpdateVersion>,
) -> Result<bool> {
    let mode = match &*version {
        Some(v) => PutMode::Update(v.clone()),
        None => PutMode::Create,
    };
    match store.put_opts(path, body.into(), PutOptions { mode, ..Default::default() }).await {
        Ok(result) => {
            *version = version_from(result.e_tag);
            Ok(true)
        }
        Err(e) if is_contention(&e) => {
            // Read the object again before the retry: the ETag we hold is not the object's.
            *version = None;
            Ok(false)
        }
        Err(e) => Err(e.into()),
    }
}

fn version_from(e_tag: Option<String>) -> Option<UpdateVersion> {
    // A store that returns no ETag cannot be CAS'd without a read: `None` makes the next write fall
    // back to `PutMode::Create`, which reloads on `AlreadyExists` and is slow but never wrong.
    e_tag.map(|e_tag| UpdateVersion { e_tag: Some(e_tag), version: None })
}

fn is_contention(e: &object_store::Error) -> bool {
    matches!(
        e,
        object_store::Error::Precondition { .. }
            | object_store::Error::AlreadyExists { .. }
            | object_store::Error::NotFound { .. }
    )
}

/// Serialize one group-committed batch: `[header][series…][crc32c]`, then zstd.
pub fn encode_fragment(series: &[SeriesRef<'_>]) -> Result<Vec<u8>> {
    let mut b = Vec::with_capacity(series.len() * 128);
    b.extend_from_slice(&FRAGMENT_MAGIC);
    b.extend_from_slice(&FRAGMENT_VERSION.to_le_bytes());
    b.extend_from_slice(&(series.len() as u32).to_le_bytes());
    for (desc, samples) in series {
        put_str(&mut b, &desc.metric_name);
        put_str(&mut b, &desc.unit);
        b.push(desc.kind as u8);
        b.push(desc.temporality as u8);
        b.push(desc.is_monotonic as u8);
        put_len(&mut b, desc.attrs.len());
        for (key, value) in &desc.attrs {
            b.push(key.scope as u8);
            put_str(&mut b, &key.name);
            put_str(&mut b, value);
        }
        match samples {
            SeriesSamples::Float(v) => {
                b.push(0);
                put_len(&mut b, v.len());
                for s in v {
                    b.extend_from_slice(&s.timestamp_ns.to_le_bytes());
                    b.extend_from_slice(&s.value.to_bits().to_le_bytes());
                }
            }
            SeriesSamples::Hist(v) => {
                b.push(1);
                put_len(&mut b, v.len());
                for s in v {
                    put_hist_sample(&mut b, s);
                }
            }
            SeriesSamples::Exp(v) => {
                b.push(2);
                put_len(&mut b, v.len());
                for s in v {
                    put_exp_sample(&mut b, s);
                }
            }
        }
    }
    let crc = crc32c::crc32c(&b);
    b.extend_from_slice(&crc.to_le_bytes());
    Ok(zstd::bulk::compress(&b, FRAGMENT_ZSTD_LEVEL)?)
}

/// Inverse of [`encode_fragment`]; a bad CRC is an error, never a silent short read.
pub fn decode_fragment(stored: &[u8]) -> Result<Vec<OwnedSeries>> {
    let raw = zstd::stream::decode_all(stored).map_err(|e| Error::BadRequest(format!("WAL fragment zstd: {e}")))?;
    let corrupt = |what: &str| Error::BadRequest(format!("corrupt WAL fragment: {what}"));
    if raw.len() < 10 || raw[..4] != FRAGMENT_MAGIC {
        return Err(corrupt("magic"));
    }
    let (payload, crc) = raw.split_at(raw.len() - 4);
    if crc32c::crc32c(payload) != u32::from_le_bytes(crc.try_into().unwrap()) {
        return Err(Error::BadRequest("corrupt WAL fragment: crc32c".into()));
    }
    let mut c = FrameReader { buf: payload, pos: 6 };
    if u16::from_le_bytes(payload[4..6].try_into().unwrap()) != FRAGMENT_VERSION {
        return Err(corrupt("version"));
    }
    let n = c.u32()? as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let metric_name = c.string()?;
        let unit = c.string()?;
        let kind = MetricKind::from_u8(c.u8()?).map_err(|_| corrupt("kind"))?;
        let temporality = Temporality::from_u8(c.u8()?).map_err(|_| corrupt("temporality"))?;
        let is_monotonic = c.u8()? != 0;
        let n_attrs = c.u32()? as usize;
        let mut attrs = std::collections::BTreeMap::new();
        for _ in 0..n_attrs {
            let scope = AttrScope::from_u8(c.u8()?).map_err(|_| corrupt("scope"))?;
            let name = c.string()?;
            let value = c.string()?;
            attrs.insert(AttrKey::new(scope, name), value);
        }
        let desc = SeriesDescriptor { metric_name, unit, kind, temporality, is_monotonic, attrs };
        let tag = c.u8()?;
        let n_samples = c.u32()? as usize;
        let samples = match tag {
            0 => {
                let mut v = Vec::with_capacity(n_samples);
                for _ in 0..n_samples {
                    let timestamp_ns = c.i64()?;
                    let value = c.f64()?;
                    v.push(Sample { timestamp_ns, value });
                }
                SeriesSamples::Float(v)
            }
            1 => {
                let mut v = Vec::with_capacity(n_samples);
                for _ in 0..n_samples {
                    v.push(c.hist_sample()?);
                }
                SeriesSamples::Hist(v)
            }
            2 => {
                let mut v = Vec::with_capacity(n_samples);
                for _ in 0..n_samples {
                    v.push(c.exp_sample()?);
                }
                SeriesSamples::Exp(v)
            }
            _ => return Err(corrupt("sample kind")),
        };
        out.push((desc, samples));
    }
    Ok(out)
}

fn put_len(b: &mut Vec<u8>, n: usize) {
    b.extend_from_slice(&(n as u32).to_le_bytes());
}

fn put_str(b: &mut Vec<u8>, s: &str) {
    put_len(b, s.len());
    b.extend_from_slice(s.as_bytes());
}

fn put_opt_f64(b: &mut Vec<u8>, v: Option<f64>) {
    match v {
        Some(x) => {
            b.push(1);
            b.extend_from_slice(&x.to_bits().to_le_bytes());
        }
        None => b.push(0),
    }
}

fn put_hist_sample(b: &mut Vec<u8>, s: &HistogramSample) {
    b.extend_from_slice(&s.start_timestamp_ns.to_le_bytes());
    b.extend_from_slice(&s.timestamp_ns.to_le_bytes());
    b.extend_from_slice(&s.count.to_le_bytes());
    put_opt_f64(b, s.sum);
    put_opt_f64(b, s.min);
    put_opt_f64(b, s.max);
    put_len(b, s.explicit_bounds.len());
    for x in &s.explicit_bounds {
        b.extend_from_slice(&x.to_bits().to_le_bytes());
    }
    put_len(b, s.bucket_counts.len());
    for &x in &s.bucket_counts {
        b.extend_from_slice(&x.to_le_bytes());
    }
}

fn put_exp_sample(b: &mut Vec<u8>, s: &ExpHistogramSample) {
    b.extend_from_slice(&s.start_timestamp_ns.to_le_bytes());
    b.extend_from_slice(&s.timestamp_ns.to_le_bytes());
    b.extend_from_slice(&s.count.to_le_bytes());
    put_opt_f64(b, s.sum);
    put_opt_f64(b, s.min);
    put_opt_f64(b, s.max);
    b.extend_from_slice(&s.scale.to_le_bytes());
    b.extend_from_slice(&s.zero_count.to_le_bytes());
    b.extend_from_slice(&s.zero_threshold.to_bits().to_le_bytes());
    for buckets in [&s.positive, &s.negative] {
        b.extend_from_slice(&buckets.offset.to_le_bytes());
        put_len(b, buckets.counts.len());
        for &x in &buckets.counts {
            b.extend_from_slice(&x.to_le_bytes());
        }
    }
}

struct FrameReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> FrameReader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos + n;
        if end > self.buf.len() {
            return Err(Error::BadRequest("corrupt WAL fragment: truncated".into()));
        }
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.u64()?))
    }

    fn string(&mut self) -> Result<String> {
        let n = self.u32()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| Error::BadRequest("corrupt WAL fragment: utf8".into()))
    }

    fn opt_f64(&mut self) -> Result<Option<f64>> {
        Ok(match self.u8()? {
            0 => None,
            1 => Some(self.f64()?),
            _ => return Err(Error::BadRequest("corrupt WAL fragment: optional flag".into())),
        })
    }

    fn hist_sample(&mut self) -> Result<HistogramSample> {
        let start_timestamp_ns = self.i64()?;
        let timestamp_ns = self.i64()?;
        let count = self.u64()?;
        let sum = self.opt_f64()?;
        let min = self.opt_f64()?;
        let max = self.opt_f64()?;
        let nb = self.u32()? as usize;
        let mut explicit_bounds = Vec::with_capacity(nb);
        for _ in 0..nb {
            explicit_bounds.push(self.f64()?);
        }
        let nc = self.u32()? as usize;
        let mut bucket_counts = Vec::with_capacity(nc);
        for _ in 0..nc {
            bucket_counts.push(self.u64()?);
        }
        Ok(HistogramSample { start_timestamp_ns, timestamp_ns, count, sum, min, max, explicit_bounds, bucket_counts })
    }

    fn exp_buckets(&mut self) -> Result<ExpBuckets> {
        let offset = self.i32()?;
        let nc = self.u32()? as usize;
        let mut counts = Vec::with_capacity(nc);
        for _ in 0..nc {
            counts.push(self.u64()?);
        }
        Ok(ExpBuckets { offset, counts })
    }

    fn exp_sample(&mut self) -> Result<ExpHistogramSample> {
        let start_timestamp_ns = self.i64()?;
        let timestamp_ns = self.i64()?;
        let count = self.u64()?;
        let sum = self.opt_f64()?;
        let min = self.opt_f64()?;
        let max = self.opt_f64()?;
        let scale = self.i32()?;
        let zero_count = self.u64()?;
        let zero_threshold = self.f64()?;
        let positive = self.exp_buckets()?;
        let negative = self.exp_buckets()?;
        Ok(ExpHistogramSample {
            start_timestamp_ns,
            timestamp_ns,
            count,
            sum,
            min,
            max,
            scale,
            zero_count,
            zero_threshold,
            positive,
            negative,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compactor::{descriptor, series_refs, Labels};
    use object_store::memory::InMemory;
    use tmb_core::CountingObjectStore;

    fn float_series(pairs: &[(&str, &str)], ts: &[i64]) -> OwnedSeries {
        let mut labels: Labels = pairs.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
        labels.sort();
        let desc = descriptor(&labels).unwrap();
        let samples = ts.iter().map(|t| Sample { timestamp_ns: *t, value: *t as f64 }).collect();
        (desc, SeriesSamples::Float(samples))
    }

    fn counting() -> CountingObjectStore {
        CountingObjectStore::new(Arc::new(InMemory::new()))
    }

    #[test]
    fn fragment_round_trip_preserves_float_bits() {
        let series = vec![(
            descriptor(&vec![("__name__".to_string(), "m".to_string()), ("a".to_string(), "b".to_string())]).unwrap(),
            SeriesSamples::Float(vec![
                Sample { timestamp_ns: 1_000_000, value: 1.5 },
                // Prometheus staleness marker: every float bit must survive.
                Sample { timestamp_ns: 2_000_000, value: f64::from_bits(0x7ff0_0000_0000_0002) },
            ]),
        )];
        let got = decode_fragment(&encode_fragment(&series_refs(&series)).unwrap()).unwrap();
        assert_eq!(got[0].0, series[0].0);
        let SeriesSamples::Float(got_samples) = &got[0].1 else { panic!("float expected") };
        let SeriesSamples::Float(want_samples) = &series[0].1 else { panic!("float expected") };
        // `Sample` compares `f64`, and NaN != NaN: compare the bits instead.
        let bits =
            |s: &[Sample]| -> Vec<(i64, u64)> { s.iter().map(|x| (x.timestamp_ns, x.value.to_bits())).collect() };
        assert_eq!(bits(got_samples), bits(want_samples));
        assert_eq!(got_samples[1].value.to_bits(), 0x7ff0_0000_0000_0002);
    }

    #[test]
    fn fragment_round_trip_preserves_histograms_and_all_scopes() {
        let hist_desc = SeriesDescriptor {
            metric_name: "h".into(),
            unit: "ms".into(),
            kind: MetricKind::Histogram,
            temporality: Temporality::Cumulative,
            is_monotonic: true,
            attrs: [
                (AttrKey::new(AttrScope::Resource, "cluster"), "c1".to_string()),
                (AttrKey::new(AttrScope::Scope, "otel.scope.name"), "s1".to_string()),
                (AttrKey::new(AttrScope::DataPoint, "route"), "/x".to_string()),
            ]
            .into(),
        };
        let exp_desc = SeriesDescriptor {
            metric_name: "e".into(),
            unit: "ms".into(),
            kind: MetricKind::ExponentialHistogram,
            temporality: Temporality::Delta,
            is_monotonic: false,
            attrs: [(AttrKey::new(AttrScope::DataPoint, "pod"), "p1".to_string())].into(),
        };
        let hist = HistogramSample {
            start_timestamp_ns: 10,
            timestamp_ns: 20,
            count: 5,
            sum: Some(12.5),
            min: Some(0.5),
            max: None,
            explicit_bounds: vec![1.0, 5.0],
            bucket_counts: vec![2, 2, 1],
        };
        let exp = ExpHistogramSample {
            start_timestamp_ns: 11,
            timestamp_ns: 21,
            count: 9,
            sum: Some(33.0),
            min: None,
            max: Some(9.0),
            scale: 3,
            zero_count: 1,
            zero_threshold: 0.001,
            positive: ExpBuckets { offset: -2, counts: vec![2, 3, 0, 3] },
            negative: ExpBuckets { offset: 1, counts: vec![1] },
        };
        let series = vec![
            (hist_desc, SeriesSamples::Hist(vec![hist.clone()])),
            (exp_desc, SeriesSamples::Exp(vec![exp.clone()])),
        ];
        let got = decode_fragment(&encode_fragment(&series_refs(&series)).unwrap()).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].0, series[0].0);
        assert_eq!(got[1].0, series[1].0);
        let SeriesSamples::Hist(got_hist) = &got[0].1 else { panic!("hist expected") };
        assert_eq!(got_hist, &vec![hist]);
        let SeriesSamples::Exp(got_exp) = &got[1].1 else { panic!("exp expected") };
        assert_eq!(got_exp, &vec![exp]);
    }

    #[test]
    fn corrupt_fragment_is_rejected() {
        let series = vec![float_series(&[("__name__", "m")], &[5])];
        let good = encode_fragment(&series_refs(&series)).unwrap();
        let raw = zstd::stream::decode_all(&good[..]).unwrap();
        let mut bad = raw.clone();
        bad[12] ^= 0xff;
        let res = decode_fragment(&zstd::bulk::compress(&bad, 3).unwrap());
        assert!(matches!(res, Err(Error::BadRequest(_))));
    }

    /// Each shard keeps its own WAL root, so two shards never share a manifest object.
    #[tokio::test]
    async fn shards_have_independent_wal_roots() {
        let store = Arc::new(InMemory::new());
        let mut a = Wal::open(store.clone(), "t", 0).await.unwrap();
        let mut b = Wal::open(store.clone(), "t", 7).await.unwrap();
        a.append(b"a".to_vec()).await.unwrap();
        b.append(b"b".to_vec()).await.unwrap();
        // Both are still on sequence 1: no cross-shard CAS contention at all.
        assert_eq!((a.next_seq(), b.next_seq()), (2, 2));
        assert_ne!(Wal::fragment_path(&shard_root("t", 0), 1), Wal::fragment_path(&shard_root("t", 7), 1));
    }

    /// The whole point of the cached ETag: a steady-state append reads no manifest.
    #[tokio::test]
    async fn steady_state_append_reads_no_manifest() {
        let store = counting();
        let mut wal = Wal::open(Arc::new(store.clone()), "t", 0).await.unwrap();
        wal.append(b"one".to_vec()).await.unwrap();
        store.reset();
        assert_eq!(wal.append(b"two".to_vec()).await.unwrap(), 2);
        assert_eq!(wal.append(b"three".to_vec()).await.unwrap(), 3);
        let snap = store.snapshot();
        assert_eq!(snap.gets(), 0, "a cached manifest version must cost 0 GETs: {snap:?}");
        // One PUT for each fragment and one for each manifest CAS.
        assert_eq!(snap.put_calls, 4, "{snap:?}");
        assert_eq!(wal.fragment_count(), 3);
    }

    /// A lost manifest CAS (HTTP 412: another writer appended first) reloads and retries.
    #[tokio::test]
    async fn a_lost_manifest_cas_reloads_and_retries() {
        let store = Arc::new(InMemory::new());
        let mut wal = Wal::open(store.clone(), "t", 0).await.unwrap();
        assert_eq!(wal.append(b"one".to_vec()).await.unwrap(), 1);
        // Another writer takes sequence 5 behind our back: our cached ETag is stale, its PUT is not.
        let path = Wal::manifest_path(&shard_root("t", 0));
        let mut theirs: Manifest =
            serde_json::from_slice(&store.get(&path).await.unwrap().bytes().await.unwrap()).unwrap();
        theirs.next_seq = 6;
        store.put(&path, serde_json::to_vec_pretty(&theirs).unwrap().into()).await.unwrap();

        assert_eq!(wal.append(b"two".to_vec()).await.unwrap(), 6, "the reload found the taken sequences");
        let manifest: Manifest =
            serde_json::from_slice(&store.get(&path).await.unwrap().bytes().await.unwrap()).unwrap();
        assert_eq!(manifest.fragments, vec![1, 6]);
        // The sequence we lost is not left behind as an orphan.
        assert!(store.get(&Wal::fragment_path(&shard_root("t", 0), 2)).await.is_err());
    }

    /// A fragment a crash left behind still owns its path: the next append steps over it instead of
    /// spinning on the same sequence forever.
    #[tokio::test]
    async fn an_orphan_fragment_is_stepped_over() {
        let store = Arc::new(InMemory::new());
        let root = shard_root("t", 0);
        let orphan: object_store::PutPayload = b"never acked".to_vec().into();
        store.put(&Wal::fragment_path(&root, 1), orphan).await.unwrap();

        let mut wal = Wal::open(store.clone(), "t", 0).await.unwrap();
        assert_eq!(wal.append(b"real".to_vec()).await.unwrap(), 2, "sequence 1 was taken by the orphan");
        assert_eq!(wal.next_seq(), 3);
        assert_eq!(wal.replayable(), vec![2], "only our fragment is in the manifest");
    }

    /// The cursor is CAS'd against its own cached ETag too, and still GCs what it covers.
    #[tokio::test]
    async fn cursor_gcs_the_fragments_it_covers() {
        let store = counting();
        let mut wal = Wal::open(Arc::new(store.clone()), "t", 0).await.unwrap();
        for payload in ["one", "two", "three"] {
            wal.append(payload.as_bytes().to_vec()).await.unwrap();
        }
        store.reset();
        wal.advance_cursor(2).await.unwrap();
        assert_eq!(wal.compacted_through_seq(), 2);
        assert_eq!(wal.replayable(), vec![3]);
        assert_eq!(wal.fragment_count(), 1);
        // Startup reads the cursor it wrote, with no GET beyond the two keys of `open`.
        let reopened = Wal::open(Arc::new(store.clone()), "t", 0).await.unwrap();
        assert_eq!(reopened.compacted_through_seq(), 2);
        assert_eq!(reopened.replayable(), vec![3]);
        // A second advance to the same sequence is a no-op.
        store.reset();
        wal.advance_cursor(2).await.unwrap();
        assert_eq!(store.snapshot().put_calls, 0);
    }
}
