//! `Server`: the zero-gap hot/flushing/block state, one group-commit WAL task per shard, the
//! flusher, the L0→L1→L2 compactor, and the query path.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tmb_core::{BlockReader, ReadOptions, Sample, SeriesDescriptor};
use tmb_promql::{PromSeries, PromqlEngine};
use tokio::sync::{mpsc, oneshot, Mutex};

use crate::catalog::{BlockCatalog, BlockEntry, S3ManifestCatalog};
use crate::compactor::{
    all_series_query, descriptor, hash_labels, into_series, read_block_into, series_refs, write_block, Labels,
    MemTable, PointMap, PointSeries, ReaderCache, SeriesKey, SeriesSamples,
};
use crate::metrics::{self, ms, round, ObservingObjectStore, QueryLog, QueryTrace, S3Profile};
use crate::proto::{CompiledQuery, Label, Query, QueryResult, ReadResponse, SampleProto, TimeSeries};
use crate::wal::{self, Wal};
use crate::{Error, Result};

/// Blocks scanned at once: enough to overlap their S3 waits, few enough to keep the S3 client (and
/// the 16-vCPU box these runs use) busy without a thundering herd of range GETs.
const SCAN_CONCURRENCY: usize = 32;
/// Query traces kept for `GET /-/queries`.
const QUERY_LOG_CAPACITY: usize = 1000;
/// Attempts at one Remote Read before a missing block becomes an error: one re-plan, plus enough
/// headroom for a compaction that stepped two levels while the re-plan was in flight.
const QUERY_ATTEMPTS: usize = 4;

/// Connection details for one named S3 store.
#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
}

/// Per-level compaction configuration.
#[derive(Debug, Clone)]
pub struct LevelConfig {
    /// Blocks of this level merged into one block of the next level once this many accumulate.
    /// Ignored on the top level, which is never compacted.
    pub fanin: usize,
    /// Logical name of the store this level's blocks live on (key into `Config::stores`).
    pub store: String,
}

/// Everything the HTTP server and the background tasks need to know.
#[derive(Debug, Clone)]
pub struct Config {
    pub listen: String,
    /// Named S3 store configs. The store named by `levels[0].store` also backs the WAL and catalog.
    pub stores: HashMap<String, StoreConfig>,
    /// Per-level config: `levels[i]` configures Li. The last entry is the top level (never
    /// compacted; its `fanin` is ignored). Default 3 entries = L0→L1→L2.
    pub levels: Vec<LevelConfig>,
    /// Key prefix of the WAL, cursor and blocks.
    pub prefix: String,
    /// Group-commit interval of one shard: how long a write may wait to share a fragment.
    pub wal_interval_ms: u64,
    /// Flush the pending batch early once it holds this many encoded bytes.
    pub wal_max_bytes: usize,
    /// Independent WALs, one per shard. One shard is the fastest on a single node (one group
    /// commit instead of several, each waiting out its own timer, and 8× fewer S3 PUTs); more
    /// shards only pay off for multi-node or multi-tenant scale-out.
    pub wal_shards: usize,
    /// Ack `POST /api/v1/write` only once the fragment is on S3.
    pub sync_wal: bool,
    pub flush_interval_s: u64,
    pub flush_max_samples: usize,
    pub compact_interval_s: u64,
    /// Simulated latency of the bucket underneath, so the server can be benchmarked like real S3.
    pub s3_profile: S3Profile,
    /// How long a catalog listing may be served from memory; `0` reads S3 on every query.
    pub catalog_cache_ms: u64,
    /// Bearer token required on read endpoints (`/api/v1/read`, `/api/v1/query`,
    /// `/api/v1/query_range`). `None` leaves them open.
    pub read_token: Option<String>,
    /// Bearer token required on write endpoints (`/api/v1/write`, `/v1/metrics`).
    /// `None` leaves them open.
    pub write_token: Option<String>,
}

impl Config {
    /// Number of compaction levels (L0..L{n-1}).
    pub fn compact_levels(&self) -> u8 {
        self.levels.len() as u8
    }

    /// Fanin for compaction out of `level` (merging into `level + 1`).
    pub fn fanin(&self, level: u8) -> usize {
        self.levels.get(level as usize).map(|l| l.fanin).unwrap_or(4)
    }

    /// Logical store name for `level`'s blocks.
    pub fn store_name(&self, level: u8) -> &str {
        self.levels.get(level as usize).map(|l| l.store.as_str()).unwrap_or("default")
    }
}

impl Default for Config {
    fn default() -> Self {
        let mut stores = HashMap::new();
        stores.insert(
            "default".into(),
            StoreConfig {
                endpoint: "http://127.0.0.1:7070".into(),
                bucket: "tmb-bench".into(),
                access_key: "tmbadmin".into(),
                secret_key: "tmbsecret123".into(),
            },
        );
        Self {
            listen: "127.0.0.1:9099".into(),
            stores,
            levels: vec![
                LevelConfig { fanin: 4, store: "default".into() },
                LevelConfig { fanin: 4, store: "default".into() },
                LevelConfig { fanin: 4, store: "default".into() },
            ],
            prefix: "tmb-server".into(),
            wal_interval_ms: 500,
            wal_max_bytes: 4 << 20,
            wal_shards: 1,
            sync_wal: true,
            flush_interval_s: 30,
            flush_max_samples: 250_000,
            compact_interval_s: 60,
            s3_profile: S3Profile::Local,
            catalog_cache_ms: 1000,
            read_token: None,
            write_token: None,
        }
    }
}

/// Rolling window of latency samples kept per compaction level.
const COMPACTION_LATENCY_SAMPLES: usize = 256;

/// Counters for `GET /-/stats` and `GET /metrics`.
#[derive(Debug)]
pub struct Stats {
    pub write_requests: AtomicU64,
    pub samples_written: AtomicU64,
    pub read_requests: AtomicU64,
    pub flushes: AtomicU64,
    pub compactions: AtomicU64,
    pub query_requests: AtomicU64,
    pub query_errors: AtomicU64,
    pub auth_failures: AtomicU64,
    /// Blocks written per level, indexed by level (0 = L0, 1 = L1, ...).
    pub blocks_written: Vec<AtomicU64>,
    /// Compaction duration samples (microseconds) per source level.
    pub compaction_duration_us: Vec<std::sync::Mutex<VecDeque<u32>>>,
    pub samples_flushed: AtomicU64,
}

impl Stats {
    pub fn new(levels: u8) -> Self {
        Self {
            write_requests: AtomicU64::new(0),
            samples_written: AtomicU64::new(0),
            read_requests: AtomicU64::new(0),
            flushes: AtomicU64::new(0),
            compactions: AtomicU64::new(0),
            query_requests: AtomicU64::new(0),
            query_errors: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            blocks_written: (0..levels).map(|_| AtomicU64::new(0)).collect(),
            compaction_duration_us: (0..levels)
                .map(|_| std::sync::Mutex::new(VecDeque::with_capacity(COMPACTION_LATENCY_SAMPLES)))
                .collect(),
            samples_flushed: AtomicU64::new(0),
        }
    }

    /// Record one compaction's duration for the given source level.
    pub fn record_compaction_duration(&self, level: u8, duration: Duration) {
        let idx = level as usize;
        if idx >= self.compaction_duration_us.len() {
            return;
        }
        let mut samples = self.compaction_duration_us[idx].lock().expect("compaction latency");
        if samples.len() == COMPACTION_LATENCY_SAMPLES {
            samples.pop_front();
        }
        samples.push_back(duration.as_micros().min(u32::MAX as u128) as u32);
    }
}

impl Default for Stats {
    fn default() -> Self {
        Self::new(3)
    }
}

/// One shard's in-memory buffers: the samples its own WAL has committed but no flush has sealed.
struct ShardState {
    /// Samples not yet captured by a flush.
    hot: MemTable,
    /// Samples of the flush in flight: still readable, so a flush is never a read gap.
    flushing: Option<Arc<MemTable>>,
}

/// One WAL shard: its own WAL, its own buffers, its own group-commit queue and flush lock.
///
/// Series are partitioned by `hash_labels(..) % wal_shards`, so a series lives in exactly one shard
/// and two shards never touch the same S3 CAS object.
struct Shard {
    wal: Mutex<Wal>,
    state: Mutex<ShardState>,
    /// Serializes this shard's flushes only: the other shards flush at the same time, on other cores.
    flush_lock: Mutex<()>,
    tx: mpsc::Sender<WriteBatch>,
    rx: Mutex<Option<mpsc::Receiver<WriteBatch>>>,
}

struct WriteBatch {
    series: Vec<(SeriesDescriptor, SeriesSamples)>,
    ack: oneshot::Sender<Result<u64, String>>,
}

impl WriteBatch {
    fn bytes(&self) -> usize {
        self.series
            .iter()
            .map(|(d, s)| {
                let attrs: usize = d.attrs.iter().map(|(k, v)| k.name.len() + v.len() + 8).sum();
                attrs + d.metric_name.len() + d.unit.len() + s.len() * s.estimated_bytes()
            })
            .sum()
    }
}

impl SeriesSamples {
    fn estimated_bytes(&self) -> usize {
        match self {
            Self::Float(_) => 16,
            Self::Hist(v) => v.first().map_or(96, |s| 64 + 8 * (s.explicit_bounds.len() + s.bucket_counts.len())),
            Self::Exp(v) => v.first().map_or(96, |s| 64 + 8 * (s.positive.counts.len() + s.negative.counts.len() + 2)),
        }
    }
}

/// Resolves which `ObjectStore` backs each compaction level, and which backs the WAL + catalog.
///
/// Levels that share a store name in [`Config::levels`] share the same `Arc`, so a single-store
/// deployment is one client however many levels there are.
struct StoreRouter {
    /// Store per level, indexed by level.
    by_level: Vec<Arc<dyn ObjectStore>>,
    /// Store name per level, indexed by level (for `BlockEntry.store`).
    names: Vec<String>,
    /// The store backing the WAL and catalog: `levels[0]`'s store.
    default: Arc<dyn ObjectStore>,
    /// The default store's name.
    default_name: String,
}

impl StoreRouter {
    fn for_level(&self, level: u8) -> &Arc<dyn ObjectStore> {
        self.by_level.get(level as usize).unwrap_or(&self.default)
    }

    fn name_for_level(&self, level: u8) -> &str {
        self.names.get(level as usize).map(String::as_str).unwrap_or(&self.default_name)
    }
}

pub struct Server {
    pub cfg: Config,
    /// Per-level store resolution.
    stores: StoreRouter,
    /// All named stores, keyed by name, for resolving `BlockEntry.store` on the read path.
    named_stores: HashMap<String, Arc<dyn ObjectStore>>,
    /// The default (WAL/catalog) store's observer, for `/-/stats` and per-query counters.
    obs: Arc<ObservingObjectStore>,
    catalog: Arc<dyn BlockCatalog>,
    shards: Vec<Shard>,
    /// Serializes flush and compaction: both mutate the catalog, and a compaction must not read a
    /// block a flush is about to publish.
    meta: Mutex<()>,
    /// Block ids are global: the catalog is one manifest whatever shard a block came from.
    next_id: AtomicU64,
    /// Open `Arc<BlockReader>`s: opening a block costs one suffix GET, so the query path keeps
    /// blocks open until a compaction replaces them.
    readers: Mutex<ReaderCache>,
    /// Held for reading by every query from before its catalog listing until its last scan is done.
    /// A compaction waits for it (for writing) before it deletes the objects it just superseded, so a
    /// query that could still name a superseded block always finishes before the object is gone.
    scanning: tokio::sync::RwLock<()>,
    pub stats: Stats,
    /// The last [`QUERY_LOG_CAPACITY`] Remote Read queries, see `GET /-/queries`.
    pub queries: QueryLog,
}

impl Server {
    /// Open a single-store server: every level, the WAL and the catalog share one store. This is
    /// the common case and what the tests use; see [`Server::open_multi`] for per-level stores.
    pub async fn open(store: Arc<dyn ObjectStore>, cfg: Config) -> Result<Arc<Self>> {
        let mut stores: HashMap<String, Arc<dyn ObjectStore>> = HashMap::new();
        stores.insert("default".into(), store.clone());
        for level in &cfg.levels {
            stores.entry(level.store.clone()).or_insert_with(|| store.clone());
        }
        Self::open_multi(stores, cfg).await
    }

    /// Open a server over named stores: each level's blocks live on the store its [`LevelConfig`]
    /// names; the WAL and catalog live on `levels[0]`'s store. Call [`Server::start`] to launch
    /// the group-commit writers and the background tasks.
    pub async fn open_multi(stores: HashMap<String, Arc<dyn ObjectStore>>, cfg: Config) -> Result<Arc<Self>> {
        // Wrap every distinct store in an observer, so the latency profile and the counters cover
        // every code path. Levels sharing a store name share the observer.
        let mut observed: HashMap<String, Arc<dyn ObjectStore>> = HashMap::new();
        let mut observers: HashMap<String, Arc<ObservingObjectStore>> = HashMap::new();
        for (name, store) in &stores {
            let obs = Arc::new(ObservingObjectStore::new(store.clone(), cfg.s3_profile));
            observers.insert(name.clone(), obs.clone());
            observed.insert(name.clone(), obs);
        }

        // Resolve each level's store. A level naming a store that is not configured is a startup
        // error, not a silent fallback: the operator meant that bucket to exist.
        let default_name = cfg.store_name(0).to_string();
        let default = observed
            .get(&default_name)
            .cloned()
            .ok_or_else(|| Error::BadRequest(format!("store '{default_name}' for L0 is not configured")))?;
        let mut by_level = Vec::with_capacity(cfg.levels.len());
        let mut names = Vec::with_capacity(cfg.levels.len());
        for level in 0..cfg.compact_levels() {
            let name = cfg.store_name(level).to_string();
            let store = observed
                .get(&name)
                .cloned()
                .ok_or_else(|| Error::BadRequest(format!("store '{name}' for L{level} is not configured")))?;
            by_level.push(store);
            names.push(name);
        }
        let router = StoreRouter { by_level, names, default: default.clone(), default_name: default_name.clone() };
        let obs = observers.get(&default_name).cloned().expect("default store has an observer");

        let catalog: Arc<dyn BlockCatalog> =
            Arc::new(S3ManifestCatalog::new(default.clone(), &cfg.prefix, Duration::from_millis(cfg.catalog_cache_ms)));
        let blocks = catalog.list_blocks().await?;
        let next_id = blocks.iter().map(|b| b.id + 1).max().unwrap_or(1);
        let shard_count = cfg.wal_shards.max(1);

        // Crash recovery: replay every fragment no flush has covered yet, one shard per task, so a
        // restart costs the slowest shard's replay rather than the sum of all of them.
        let recovered = futures::future::try_join_all((0..shard_count).map(|shard| {
            let store = default.clone();
            let prefix = cfg.prefix.clone();
            async move {
                let mut wal = Wal::open(store, &prefix, shard).await?;
                let replay = wal.replayable();
                let mut hot = MemTable::default();
                for seq in &replay {
                    // Ascending sequence order, or a replayed duplicate timestamp would keep the
                    // older value.
                    for (desc, samples) in wal.load_fragment(*seq).await? {
                        hot.insert_series(&desc, &samples);
                    }
                    hot.max_seq = *seq;
                }
                // A crash between the cursor CAS and the GC leaves fragments the cursor covers.
                if let Err(e) = wal.advance_cursor(wal.compacted_through_seq()).await {
                    eprintln!("tmb-server: WAL GC of shard {shard} at startup failed: {e}");
                }
                let (tx, rx) = mpsc::channel(1024);
                let recovered_samples = hot.samples;
                let shard = Shard {
                    wal: Mutex::new(wal),
                    state: Mutex::new(ShardState { hot, flushing: None }),
                    flush_lock: Mutex::new(()),
                    tx,
                    rx: Mutex::new(Some(rx)),
                };
                Ok::<_, Error>((shard, replay.len(), recovered_samples))
            }
        }))
        .await?;
        let fragments: usize = recovered.iter().map(|(_, fragments, _)| *fragments).sum();
        let recovered_samples: usize = recovered.iter().map(|(_, _, samples)| *samples).sum();
        let shards: Vec<Shard> = recovered.into_iter().map(|(shard, _, _)| shard).collect();
        if fragments > 0 {
            eprintln!(
                "tmb-server: recovered {fragments} WAL fragment(s), {recovered_samples} sample(s) \
                 into {} hot memtable(s)",
                shards.len()
            );
        }
        let compact_levels = cfg.compact_levels();
        Ok(Arc::new(Self {
            cfg,
            stores: router,
            named_stores: observed,
            obs,
            catalog,
            shards,
            meta: Mutex::new(()),
            next_id: AtomicU64::new(next_id),
            readers: Mutex::new(ReaderCache::new()),
            scanning: tokio::sync::RwLock::new(()),
            stats: Stats::new(compact_levels),
            queries: QueryLog::new(QUERY_LOG_CAPACITY),
        }))
    }

    /// Spawn one group-commit WAL writer per shard, the flusher and the compactor.
    pub async fn start(self: &Arc<Self>) {
        for (index, shard) in self.shards.iter().enumerate() {
            let Some(rx) = shard.rx.lock().await.take() else { continue };
            tokio::spawn(wal_loop(self.clone(), index, rx));
        }
        tokio::spawn(flush_loop(self.clone()));
        tokio::spawn(compact_loop(self.clone()));
    }

    // ---- write path -------------------------------------------------------------------------

    /// Partition samples by `hash_labels(..) % wal_shards` and buffer them per shard; with
    /// `sync_wal` this returns once every touched shard's fragment is on S3.
    #[tracing::instrument(name = "remote_write", skip_all, fields(series = series.len()))]
    pub async fn write(&self, series: Vec<(Labels, Vec<Sample>)>) -> Result<u64> {
        if series.is_empty() {
            return Ok(0);
        }
        // Prometheus Remote Write 1.0 stays float-only; its shard key remains the label hash so
        // the existing partitioning is bit-for-bit unchanged.
        let mut items = Vec::with_capacity(series.len());
        for (labels, samples) in series {
            if samples.is_empty() {
                continue;
            }
            items.push((hash_labels(&labels), descriptor(&labels)?, SeriesSamples::Float(samples)));
        }
        self.write_items(items).await
    }

    /// Unified write path shared by OTLP `/v1/metrics`, Prometheus Remote Write 1.0 and 2.0:
    /// every datapoint kind and all three attribute scopes go through the same durable WAL,
    /// hot memtable, flusher and compactor.
    pub async fn write_series(&self, series: Vec<(SeriesDescriptor, SeriesSamples)>) -> Result<u64> {
        let mut items = Vec::with_capacity(series.len());
        for (desc, samples) in series {
            if samples.is_empty() {
                continue;
            }
            items.push((desc.series_hash(), desc, samples));
        }
        self.write_items(items).await
    }

    async fn write_items(&self, items: Vec<(u64, SeriesDescriptor, SeriesSamples)>) -> Result<u64> {
        if items.is_empty() {
            return Ok(0);
        }
        // Hashing and partitioning happen here, on the HTTP worker's core: eight concurrent writes
        // use eight cores, and each shard's commit further down is a separate task.
        let shards = self.shards.len();
        let mut parts: Vec<Vec<(SeriesDescriptor, SeriesSamples)>> = vec![Vec::new(); shards];
        for (hash, desc, samples) in items {
            let shard = (hash % shards as u64) as usize;
            parts[shard].push((desc, samples));
        }
        let mut acks = Vec::new();
        for (shard, part) in parts.into_iter().enumerate() {
            if part.is_empty() {
                continue;
            }
            let (ack, rx) = oneshot::channel();
            let batch = WriteBatch { series: part, ack };
            self.shards[shard].tx.send(batch).await.map_err(|_| Error::WalCommit("WAL task stopped".into()))?;
            acks.push(rx);
        }
        self.stats.write_requests.fetch_add(1, Ordering::Relaxed);
        if !self.cfg.sync_wal {
            return Ok(0);
        }
        // Every touched shard commits its own fragment concurrently: the write is durable on the
        // slowest of them, not on the sum of them.
        let seqs = futures::future::try_join_all(acks.into_iter().map(|rx| async move {
            match rx.await {
                Ok(Ok(seq)) => Ok(seq),
                Ok(Err(e)) => Err(Error::WalCommit(e)),
                Err(_) => Err(Error::WalCommit("WAL commit cancelled".into())),
            }
        }))
        .await?;
        Ok(seqs.into_iter().max().unwrap_or(0))
    }

    #[tracing::instrument(name = "wal_commit", skip_all, fields(shard, batches = batches.len()))]
    async fn commit_shard(self: &Arc<Self>, shard: usize, batches: &[WriteBatch]) -> Result<u64> {
        // One table per group commit deduplicates the descriptors inside the window: a client that
        // repeats a series pays one descriptor in the fragment, not five.
        let mut mem = MemTable::default();
        for b in batches {
            for (desc, samples) in &b.series {
                mem.insert_series(desc, samples);
            }
        }
        let refs = mem.refs();
        let seq = {
            let mut wal = self.shards[shard].wal.lock().await;
            wal.append(wal::encode_fragment(&refs)?).await?
        };
        let flush_now = {
            let mut st = self.shards[shard].state.lock().await;
            st.hot.merge(&mem);
            st.hot.max_seq = st.hot.max_seq.max(seq);
            st.hot.samples >= self.cfg.flush_max_samples
        };
        self.stats.samples_written.fetch_add(mem.samples as u64, Ordering::Relaxed);
        if flush_now {
            let server = self.clone();
            tokio::spawn(async move {
                if let Err(e) = server.flush_shard(shard).await {
                    eprintln!("tmb-server: size-triggered flush of shard {shard} failed: {e}");
                }
            });
        }
        Ok(seq)
    }

    // ---- flush ------------------------------------------------------------------------------

    /// Seal every shard's hot memtable into an L0 `.tmb` block, then advance that shard's WAL
    /// cursor and GC its fragments. The shards flush in parallel, on separate cores.
    ///
    /// Zero read gap, per shard: its samples move from `hot` to `flushing` under one lock and stay
    /// readable until its block is in the catalog.
    #[tracing::instrument(name = "flush", skip_all)]
    pub async fn flush(&self) -> Result<Vec<BlockEntry>> {
        let _meta = self.meta.lock().await;
        let flushed =
            futures::future::try_join_all((0..self.shards.len()).map(|shard| self.flush_shard(shard))).await?;
        Ok(flushed.into_iter().flatten().collect())
    }

    async fn flush_shard(&self, shard: usize) -> Result<Option<BlockEntry>> {
        let s = &self.shards[shard];
        let _flush = s.flush_lock.lock().await;
        let (snapshot, seq, id) = {
            let mut st = s.state.lock().await;
            if st.hot.is_empty() {
                return Ok(None);
            }
            let seq = st.hot.max_seq;
            let snapshot = Arc::new(std::mem::replace(&mut st.hot, MemTable::empty_after(seq)));
            st.flushing = Some(snapshot.clone());
            (snapshot, seq, self.next_id.fetch_add(1, Ordering::Relaxed))
        };
        let path = Path::from(format!("{}/blocks/L0-{id}-{}.tmb", self.cfg.prefix, now_unix_ns()));
        let l0_store = self.stores.for_level(0);
        let l0_name = self.stores.name_for_level(0);
        let entry = match write_block(l0_store.as_ref(), l0_name, &path, 0, id, &snapshot.refs()).await {
            Ok(entry) => entry,
            Err(e) => {
                self.abort_flush(shard, &snapshot).await;
                return Err(e);
            }
        };
        if let Err(e) = self.catalog.register_block(entry.clone()).await {
            self.abort_flush(shard, &snapshot).await;
            let _ = l0_store.delete(&path).await;
            return Err(e);
        }
        {
            let mut st = s.state.lock().await;
            st.flushing = None;
        }
        self.stats.flushes.fetch_add(1, Ordering::Relaxed);
        self.stats.blocks_written[0].fetch_add(1, Ordering::Relaxed);
        self.stats.samples_flushed.fetch_add(entry.num_samples, Ordering::Relaxed);
        // The block is live, so the samples are durable: a cursor/GC failure only leaves fragments
        // that the next flush prunes.
        let cursor = {
            let mut wal = s.wal.lock().await;
            wal.advance_cursor(seq).await
        };
        if let Err(e) = cursor {
            eprintln!(
                "tmb-server: WAL cursor advance of shard {shard} failed ({e}); fragments stay until the next flush"
            );
        }
        Ok(Some(entry))
    }

    /// Give a shard's samples back to its `hot` buffer after a failed upload: nothing is lost and
    /// nothing is readable twice (`flushing` is cleared before the merge).
    async fn abort_flush(&self, shard: usize, snapshot: &Arc<MemTable>) {
        let mut st = self.shards[shard].state.lock().await;
        st.flushing = None;
        // Older `snapshot` samples must come first, or a rolled-back flush would revert a
        // duplicate timestamp to the older value instead of keeping the newer `hot` one.
        let mut restored = (**snapshot).clone();
        restored.merge(&st.hot);
        st.hot = restored;
    }

    // ---- compaction -------------------------------------------------------------------------

    /// Compact every level that has reached its configured fanin, from L0 up to the second-highest
    /// level. The top level is never compacted.
    ///
    /// `fanin_override` replaces every level's configured fanin for this call: the manual
    /// `POST /-/compact` passes `Some(2)` to drain all levels of what the periodic loop left
    /// behind; the background loop passes `None` to use each level's own fanin. One call compacts
    /// at most one group per level, so a level with many blocks catches up one group at a time.
    pub async fn compact(&self, fanin_override: Option<usize>) -> Result<Vec<BlockEntry>> {
        let mut written = Vec::new();
        // Bottom-up: L0→L1 frees L0 blocks, then L1→L2 can use the L1 blocks just produced, etc.
        for level in 0..self.cfg.compact_levels().saturating_sub(1) {
            let fanin = fanin_override.unwrap_or_else(|| self.cfg.fanin(level)).max(2);
            if let Some(entry) = self.compact_level(level, fanin).await? {
                written.push(entry);
            }
        }
        Ok(written)
    }

    /// Merge up to `min_fanin.max(wal_shards)` of the **oldest** blocks of `level` into one block
    /// of `level + 1`.
    ///
    /// A bounded fanin keeps a level from being rewritten in full on every window: the rest of the
    /// level stays as it is, and the new block lands next to it, so a query reads several blocks of
    /// the same level in parallel instead of one giant one. The `wal_shards` floor is what keeps
    /// one round of per-shard L0 flushes from taking eight compactions to drain.
    async fn compact_level(&self, level: u8, min_fanin: usize) -> Result<Option<BlockEntry>> {
        let compaction_started = Instant::now();
        let _meta = self.meta.lock().await;
        let mut sources: Vec<BlockEntry> =
            self.catalog.list_blocks().await?.into_iter().filter(|b| b.level == level).collect();
        sources.sort_by_key(|b| b.id);
        if sources.len() < min_fanin {
            return Ok(None);
        }
        sources.truncate(min_fanin.max(self.shards.len()));
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        // Blocks in ascending id order: the newest block wins an identical timestamp.
        let mut points = PointMap::new();
        for block in &sources {
            let reader = self.reader(block).await?;
            read_block_into(&reader, &all_series_query(&reader), &mut points).await?;
        }
        let series = into_series(points);
        let out_level = level + 1;
        let path = Path::from(format!("{}/blocks/L{out_level}-{id}-{}.tmb", self.cfg.prefix, now_unix_ns()));
        let out_store = self.stores.for_level(out_level);
        let out_name = self.stores.name_for_level(out_level);
        let entry = write_block(out_store.as_ref(), out_name, &path, out_level, id, &series_refs(&series)).await?;
        let ids: Vec<u64> = sources.iter().map(|b| b.id).collect();
        if let Err(e) = self.catalog.swap_compacted(&ids, entry.clone()).await {
            let _ = out_store.delete(&path).await;
            return Err(e);
        }
        {
            let mut readers = self.readers.lock().await;
            for id in &ids {
                readers.remove(id);
            }
        }
        // Superseded blocks are already unreachable through the catalog: a query that starts now sees
        // the new block and can never name them. One that started earlier may still be scanning them,
        // so wait for those scans to finish before the objects go — otherwise a live query opens a
        // deleted object, answers 500, and a Prometheus remote-read client turns that into a warning
        // *and an empty result* (`storage/secondary.go`).
        //
        // The wait is unbounded on purpose: it ends with the slowest in-flight scan (the traces put a
        // scan at 45 ms p50, ~600 ms p95), it leaks nothing, and it cannot deadlock — a query takes no
        // other server lock the compactor holds, and a query that starts after the swap never names
        // these objects. New queries do queue behind this guard while it is held, so the cost is a
        // scan-length pause in the query path once per compaction.
        drop(self.scanning.write().await);
        for block in &sources {
            let store = self.store_for_block(block);
            let _ = store.delete(&Path::from(block.path.clone())).await;
        }
        self.stats.compactions.fetch_add(1, Ordering::Relaxed);
        let out_level = (level + 1) as usize;
        if out_level < self.stats.blocks_written.len() {
            self.stats.blocks_written[out_level].fetch_add(1, Ordering::Relaxed);
        }
        self.stats.record_compaction_duration(level, compaction_started.elapsed());
        tracing::info!(level, blocks = ids.len(), samples = entry.num_samples, "compacted");
        Ok(Some(entry))
    }

    /// Resolve the store a catalog entry lives on: its recorded `store` name when set (blocks
    /// written with per-level stores), else the store its `level` maps to (older blocks).
    fn store_for_block(&self, block: &BlockEntry) -> Arc<dyn ObjectStore> {
        if !block.store.is_empty() {
            if let Some(s) = self.named_stores.get(&block.store) {
                return s.clone();
            }
        }
        self.stores.for_level(block.level).clone()
    }

    async fn reader(&self, block: &BlockEntry) -> Result<Arc<BlockReader>> {
        if let Some(reader) = self.readers.lock().await.get(&block.id) {
            return Ok(reader.clone());
        }
        let store = self.store_for_block(block);
        let reader = Arc::new(BlockReader::open(store, Path::from(block.path.clone()), ReadOptions::default()).await?);
        self.readers.lock().await.insert(block.id, reader.clone());
        Ok(reader)
    }

    // ---- read path --------------------------------------------------------------------------

    /// Answer every Remote Read query over `hot ∪ flushing ∪ overlapping blocks`, and record one
    /// [`QueryTrace`] per query.
    #[tracing::instrument(name = "remote_read", skip_all, fields(queries = queries.len()))]
    pub async fn read(&self, queries: &[Query]) -> Result<ReadOutcome> {
        self.stats.read_requests.fetch_add(queries.len() as u64, Ordering::Relaxed);
        let started = Instant::now();
        let mut results = Vec::with_capacity(queries.len());
        let mut traces = Vec::with_capacity(queries.len());
        for query in queries {
            let q = CompiledQuery::from_proto(query)?;
            let id = self.queries.next_id();
            let query_started = Instant::now();
            // Its own S3 counters on this task: a parallel scan below stays on this task, so every
            // GET it makes lands in this query's numbers and in nobody else's.
            let (answer, io) = metrics::scope(self.query(&q)).await;
            // A failed read is not a client error: Prometheus treats a remote read as *secondary*
            // storage (`storage/secondary.go`), so a 5xx here becomes a **warning plus an empty series
            // set** on the client — a silently wrong empty answer. It must never pass unnoticed.
            let (timeseries, phases) = match answer {
                Ok(answer) => answer,
                Err(e) => {
                    tracing::error!(
                        query_id = id,
                        matchers = %matchers_string(&q),
                        min_ts_ms = q.min_ts_ns / 1_000_000,
                        max_ts_ms = q.max_ts_ns / 1_000_000,
                        error = ?e,
                        "remote read failed"
                    );
                    return Err(e);
                }
            };
            traces.push(QueryTrace {
                id,
                query_matchers: matchers_string(&q),
                min_ts_ms: q.min_ts_ns / 1_000_000,
                max_ts_ms: q.max_ts_ns / 1_000_000,
                time_range_ms: (q.max_ts_ns - q.min_ts_ns) / 1_000_000,
                catalog_ms: phases.catalog_ms,
                scan_ms: phases.scan_ms,
                s3_io_ms: io.io_ms,
                merge_ms: phases.merge_ms,
                encode_ms: 0.0,
                total_ms: ms(query_started.elapsed()),
                blocks_scanned: phases.blocks,
                s3_gets: io.gets,
                s3_bytes: io.bytes,
                series_returned: timeseries.len() as u64,
                samples_returned: timeseries.iter().map(|ts| ts.samples.len() as u64).sum(),
            });
            results.push(QueryResult { timeseries });
        }
        // One protobuf body for the whole request, so its encode time lands on the last trace: a
        // Remote Read request carries one query in practice, and the header set is that trace too.
        let encode_started = Instant::now();
        let body = crate::proto::encode_read_response(&ReadResponse { results })?;
        let encode_ms = ms(encode_started.elapsed());
        if let Some(last) = traces.last_mut() {
            last.encode_ms = encode_ms;
            last.total_ms = ms(started.elapsed());
        }
        let trace = traces.last().cloned().unwrap_or_default();
        for trace in traces {
            self.queries.push(trace);
        }
        Ok(ReadOutcome { body, trace })
    }

    async fn query(&self, q: &CompiledQuery) -> Result<(Vec<TimeSeries>, Phases)> {
        // A block named by an older catalog listing is gone: re-plan against the current catalog
        // instead of failing the read. The scan barrier below already keeps compaction from deleting
        // a block a query could still open, so this is a safety net (an operator deleting an object, a
        // gateway dropping one) — and one attempt is not enough: a single `compact()` call walks
        // L0→L1 and then L1→L2, so a re-planed query can lose its block a second time.
        let mut attempt = 0;
        loop {
            match self.query_once(q).await {
                Err(e) if is_missing_object(&e) && attempt < QUERY_ATTEMPTS => attempt += 1,
                other => return other,
            }
        }
    }

    async fn query_once(&self, q: &CompiledQuery) -> Result<(Vec<TimeSeries>, Phases)> {
        let (points, mut phases) = self.query_points(q, false).await?;
        let conversion_started = Instant::now();
        let timeseries = points
            .into_iter()
            .filter_map(|(key, ps)| {
                // Remote Read 1.0 only carries scalar (float) samples; histograms are read via
                // PromQL `histogram_quantile` / SQL.
                let PointSeries::Float(samples) = ps else { return None };
                if samples.is_empty() {
                    return None;
                }
                Some(TimeSeries {
                    // Prometheus wants labels sorted by name, `__name__` in its sorted position.
                    labels: key.labels().into_iter().map(|(name, value)| Label { name, value }).collect(),
                    samples: samples
                        .into_iter()
                        .map(|(ts_ns, value)| SampleProto { value, timestamp: ts_ns / 1_000_000 })
                        .collect(),
                    histograms: Vec::new(),
                })
            })
            .collect();
        phases.merge_ms += ms(conversion_started.elapsed());
        Ok((timeseries, phases))
    }

    pub async fn discover(&self, q: &CompiledQuery) -> Result<Vec<Labels>> {
        let mut attempt = 0;
        loop {
            match self.query_points(q, true).await {
                Err(e) if is_missing_object(&e) && attempt < QUERY_ATTEMPTS => attempt += 1,
                Ok((points, _)) => {
                    return Ok(points
                        .into_iter()
                        .filter(|(_, points)| !points.is_empty())
                        .map(|(key, _)| key.labels())
                        .collect());
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn query_points(&self, q: &CompiledQuery, include_histograms: bool) -> Result<(PointMap, Phases)> {
        let mut phases = Phases::default();
        // Snapshot the in-memory buffers of every shard first, each under its own lock: a flush
        // moves samples from `hot` to `flushing` to a new block at any moment, so taking all the
        // buffers before reading the catalog can only ever see a sample twice (which
        // deduplicates), never zero times.
        let (flushing, hot) = {
            let mut flushing = PointMap::new();
            let mut hot = PointMap::new();
            for shard in &self.shards {
                let st = shard.state.lock().await;
                if let Some(mem) = &st.flushing {
                    collect_memtable_impl(mem, q, &mut flushing, include_histograms);
                }
                collect_memtable_impl(&st.hot, q, &mut hot, include_histograms);
            }
            (flushing, hot)
        };

        // From before the catalog listing until the last scan is done: a compaction may not delete an
        // object this listing names while this query can still open it. See `compact_level`.
        let scanning = self.scanning.read().await;
        let listing = Instant::now();
        let blocks = self.catalog.list_overlapping(q.min_ts_ns, q.max_ts_ns, None).await?;
        phases.catalog_ms = ms(listing.elapsed());
        if blocks.is_empty() {
            // Should never happen once a flush has published a block: a query that scans nothing
            // answers "no series", which a client cannot tell apart from a real empty result.
            tracing::warn!(
                matchers = %matchers_string(q),
                hot = hot.len(),
                flushing = flushing.len(),
                "query listed no blocks"
            );
        }

        // Every overlapping block scans concurrently, each into its own map: an alert over a dozen
        // blocks waits for the slowest one, not for the sum of them.
        let timeout_free = Instant::now();
        let mut scanned: Vec<(u64, PointMap)> = futures::stream::iter(blocks.into_iter().map(|block| async move {
            let points = match q.metric_names(block.metrics.iter().map(String::as_str)) {
                // No metric of this query lives in the block: no reader, no GET.
                Some(names) if names.is_empty() => PointMap::new(),
                names => {
                    let reader = self.reader(&block).await?;
                    let scan = tmb_core::ScanQuery {
                        metric_names: names,
                        attr_filters: q.attr_filters(),
                        min_ts_ns: Some(q.min_ts_ns),
                        max_ts_ns: Some(q.max_ts_ns),
                        ..all_series_query(&reader)
                    };
                    let mut points = PointMap::new();
                    read_block_into(&reader, &scan, &mut points).await?;
                    points
                }
            };
            Ok::<_, Error>((block.id, points))
        }))
        .buffer_unordered(SCAN_CONCURRENCY)
        .collect::<Vec<Result<(u64, PointMap)>>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
        phases.scan_ms = ms(timeout_free.elapsed());
        phases.blocks = scanned.len() as u64;
        // Every block this query named has been read: the merge below is in memory only.
        drop(scanning);

        // Oldest block first, so a newer block overwrites a duplicate timestamp, whatever order the
        // scans happened to finish in.
        let merging = Instant::now();
        scanned.sort_by_key(|(id, _)| *id);
        let mut points = PointMap::new();
        for (_, per_block) in scanned {
            overlay(&mut points, per_block);
        }
        // `blocks` < `flushing` < `hot`, newest last.
        overlay(&mut points, flushing);
        overlay(&mut points, hot);
        phases.merge_ms = ms(merging.elapsed());
        Ok((points, phases))
    }

    // ---- PromQL HTTP API --------------------------------------------------------------------

    /// Instant PromQL evaluation over every live `.tmb` block.
    pub async fn promql_instant(&self, expr: &str, ts_ns: i64) -> Result<(Vec<PromSeries>, QueryTrace)> {
        self.promql(expr, ts_ns, ts_ns, None).await
    }

    /// Range PromQL evaluation over every live `.tmb` block.
    pub async fn promql_range(
        &self,
        expr: &str,
        start_ns: i64,
        end_ns: i64,
        step_ns: i64,
    ) -> Result<(Vec<PromSeries>, QueryTrace)> {
        self.promql(expr, start_ns, end_ns, Some(step_ns)).await
    }

    async fn promql(
        &self,
        expr: &str,
        start_ns: i64,
        end_ns: i64,
        step_ns: Option<i64>,
    ) -> Result<(Vec<PromSeries>, QueryTrace)> {
        let mut attempt = 0;
        let id = self.queries.next_id();
        let started = Instant::now();
        loop {
            let (gets0, bytes0, micros0) = metrics::global_get_counters();
            let (answer, io) = metrics::scope(self.promql_once(expr, start_ns, end_ns, step_ns)).await;
            match answer {
                Err(e) if is_missing_object(&e) && attempt < QUERY_ATTEMPTS => attempt += 1,
                Ok((series, blocks, catalog_ms)) => {
                    let (gets1, bytes1, micros1) = metrics::global_get_counters();
                    let total_ms = ms(started.elapsed());
                    let samples_returned: u64 = series.iter().map(|s| s.samples.len() as u64).sum();
                    let s3_gets = gets1.saturating_sub(gets0).max(io.gets);
                    let s3_bytes = bytes1.saturating_sub(bytes0).max(io.bytes);
                    let s3_io_ms = ((micros1.saturating_sub(micros0)) as f64 / 1e3).max(io.io_ms);
                    let trace = QueryTrace {
                        id,
                        query_matchers: expr.to_string(),
                        min_ts_ms: start_ns / 1_000_000,
                        max_ts_ms: end_ns / 1_000_000,
                        time_range_ms: (end_ns - start_ns) / 1_000_000,
                        catalog_ms,
                        scan_ms: total_ms - catalog_ms,
                        s3_io_ms,
                        merge_ms: 0.0,
                        encode_ms: 0.0,
                        total_ms,
                        blocks_scanned: blocks,
                        s3_gets,
                        s3_bytes,
                        series_returned: series.len() as u64,
                        samples_returned,
                    };
                    self.queries.push(trace.clone());
                    // Info-level one-liner so query cost is visible in logs without scraping.
                    tracing::info!(
                        total_ms = round(total_ms),
                        catalog_ms = round(catalog_ms),
                        s3_io_ms = round(s3_io_ms),
                        s3_gets,
                        s3_bytes,
                        blocks,
                        series = series.len(),
                        samples = samples_returned,
                        "promql query"
                    );
                    return Ok((series, trace));
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn promql_once(
        &self,
        expr: &str,
        start_ns: i64,
        end_ns: i64,
        step_ns: Option<i64>,
    ) -> Result<(Vec<PromSeries>, u64, f64)> {
        let scanning = self.scanning.read().await;
        let catalog_started = Instant::now();
        // Only open readers for blocks that can contain data the expression needs. The lookback
        // covers range selectors ([5m]), offsets, and the default instant-selector window, so a
        // "last 5m" query never pays S3 GETs for blocks holding weeks-old data.
        let lookback_ns = tmb_promql::max_lookback_ns(expr);
        let min_ts_ns = start_ns.saturating_sub(lookback_ns);
        let all_blocks = self.catalog.list_blocks().await?;
        let total_blocks = all_blocks.len();
        let blocks: Vec<_> = all_blocks.into_iter().filter(|b| b.overlaps(min_ts_ns, end_ns, None)).collect();
        if blocks.len() < total_blocks {
            tracing::debug!(
                matching = blocks.len(),
                total = total_blocks,
                lookback_ms = lookback_ns / 1_000_000,
                "promql block pre-filter"
            );
        }
        // Open readers concurrently: each open is one S3 suffix GET, so sequential opens
        // serialize N × latency while parallel opens pay ~1× latency for the slowest block.
        let readers: Vec<_> = futures::future::try_join_all(blocks.iter().map(|block| async move {
            let reader_started = Instant::now();
            let reader = self.reader(block).await?;
            let open_ms = ms(reader_started.elapsed());
            if open_ms > 1.0 {
                tracing::debug!(
                    block_id = block.id,
                    level = block.level,
                    open_ms = round(open_ms),
                    "block reader open"
                );
            }
            Ok::<_, Error>(reader)
        }))
        .await?;
        let catalog_ms = ms(catalog_started.elapsed());
        let blocks_scanned = readers.len() as u64;
        let eval_started = Instant::now();
        let engine = PromqlEngine::new_multi(readers);
        let series = match step_ns {
            Some(step) => engine.eval_range(expr, start_ns, end_ns, step).await?,
            None => engine.eval_instant(expr, start_ns).await?,
        };
        let eval_ms = ms(eval_started.elapsed());
        tracing::debug!(eval_ms = round(eval_ms), blocks = blocks_scanned, "promql engine eval");
        drop(scanning);
        Ok((series, blocks_scanned, catalog_ms))
    }

    /// `GET /-/queries`.
    pub fn queries_json(&self) -> serde_json::Value {
        self.queries.json()
    }

    /// `POST /-/queries/reset`: a clean phase for a benchmark, which keeps the ids increasing.
    pub fn reset_queries(&self) {
        self.queries.reset();
        self.obs.reset_latencies();
    }

    /// `GET /-/stats`.
    pub async fn stats_json(&self) -> Result<serde_json::Value> {
        // Per-shard WAL numbers, plus the aggregates the hash-based view never needs: a shard is the
        // unit that commits, so this is where a lagging group commit shows up.
        let mut shards = Vec::with_capacity(self.shards.len());
        let mut next_seq_sum = 0u64;
        let mut fragments_written = 0u64;
        let mut compacted_sum = 0u64;
        let mut fragments = 0u64;
        for (index, shard) in self.shards.iter().enumerate() {
            let wal = shard.wal.lock().await;
            next_seq_sum += wal.next_seq();
            fragments_written += wal.next_seq() - 1;
            compacted_sum += wal.compacted_through_seq();
            fragments += wal.fragment_count() as u64;
            shards.push(serde_json::json!({
                "shard": index,
                "next_seq": wal.next_seq(),
                "compacted_through_seq": wal.compacted_through_seq(),
                "fragments": wal.fragment_count(),
            }));
        }
        let blocks = self.catalog.list_blocks().await?;
        let mut hot = 0usize;
        let mut flushing = 0usize;
        for shard in &self.shards {
            let st = shard.state.lock().await;
            hot += st.hot.samples;
            flushing += st.flushing.as_ref().map_or(0, |f| f.samples);
        }
        Ok(serde_json::json!({
            "ready": true,
            "hot_samples": hot,
            "flushing_samples": flushing,
            "blocks": blocks.iter().map(|b| serde_json::json!({
                "id": b.id, "level": b.level, "num_series": b.num_series,
                "num_samples": b.num_samples, "metrics": b.metrics.len(),
            })).collect::<Vec<_>>(),
            "blocks_by_level": (0..self.cfg.compact_levels()).map(|l| {
                blocks.iter().filter(|b| b.level == l).count()
            }).collect::<Vec<_>>(),
            "wal_shards": self.shards.len(),
            "wal": {
                // `next_seq` sums across shards (each starts at 1), `fragments_written` is the
                // total number of fragments ever committed.
                "next_seq": next_seq_sum,
                "next_seq_sum": next_seq_sum,
                "fragments_written": fragments_written,
                "compacted_through_seq": compacted_sum,
                "fragments": fragments,
                "shards": shards,
            },
            "s3": self.obs.stats_json(),
            "write_requests": self.stats.write_requests.load(Ordering::Relaxed),
            "samples_written": self.stats.samples_written.load(Ordering::Relaxed),
            "read_requests": self.stats.read_requests.load(Ordering::Relaxed),
            "flushes": self.stats.flushes.load(Ordering::Relaxed),
            "compactions": self.stats.compactions.load(Ordering::Relaxed),
            "sync_wal": self.cfg.sync_wal,
        }))
    }

    /// Prometheus text exposition format for `GET /metrics`.
    pub async fn metrics_text(&self) -> Result<String> {
        let stats = self.stats_json().await?;
        let mut out = String::with_capacity(4096);
        let s = &stats;

        // ---- Counters ----
        out.push_str("# TYPE tmb_write_requests_total counter\n");
        out.push_str(&format!("tmb_write_requests_total {}\n", s["write_requests"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_samples_written_total counter\n");
        out.push_str(&format!("tmb_samples_written_total {}\n", s["samples_written"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_read_requests_total counter\n");
        out.push_str(&format!("tmb_read_requests_total {}\n", s["read_requests"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_query_requests_total counter\n");
        out.push_str(&format!("tmb_query_requests_total {}\n", self.stats.query_requests.load(Ordering::Relaxed)));
        out.push_str("# TYPE tmb_query_errors_total counter\n");
        out.push_str(&format!("tmb_query_errors_total {}\n", self.stats.query_errors.load(Ordering::Relaxed)));
        out.push_str("# TYPE tmb_auth_failures_total counter\n");
        out.push_str(&format!("tmb_auth_failures_total {}\n", self.stats.auth_failures.load(Ordering::Relaxed)));
        out.push_str("# TYPE tmb_flushes_total counter\n");
        out.push_str(&format!("tmb_flushes_total {}\n", s["flushes"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_compactions_total counter\n");
        out.push_str(&format!("tmb_compactions_total {}\n", s["compactions"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_samples_flushed_total counter\n");
        out.push_str(&format!("tmb_samples_flushed_total {}\n", self.stats.samples_flushed.load(Ordering::Relaxed)));

        out.push_str("# TYPE tmb_blocks_written_total counter\n");
        for (level, counter) in self.stats.blocks_written.iter().enumerate() {
            out.push_str(&format!(
                "tmb_blocks_written_total{{level=\"{level}\"}} {}\n",
                counter.load(Ordering::Relaxed)
            ));
        }

        // WAL counters
        let wal = &s["wal"];
        out.push_str("# TYPE tmb_wal_fragments_written_total counter\n");
        out.push_str(&format!("tmb_wal_fragments_written_total {}\n", wal["fragments_written"].as_u64().unwrap_or(0)));

        // S3 request counters
        if let Some(s3) = s["s3"].as_object() {
            out.push_str("# TYPE tmb_s3_requests_total counter\n");
            for op in ["get", "put", "delete", "head"] {
                if let Some(op_stats) = s3.get(op) {
                    let calls = op_stats["calls"].as_u64().unwrap_or(0);
                    out.push_str(&format!("tmb_s3_requests_total{{op=\"{op}\"}} {calls}\n"));
                }
            }
        }

        // ---- Gauges ----
        out.push_str("# TYPE tmb_ready gauge\n");
        out.push_str(&format!("tmb_ready {}\n", if s["ready"].as_bool().unwrap_or(false) { 1 } else { 0 }));
        out.push_str("# TYPE tmb_hot_samples gauge\n");
        out.push_str(&format!("tmb_hot_samples {}\n", s["hot_samples"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_flushing_samples gauge\n");
        out.push_str(&format!("tmb_flushing_samples {}\n", s["flushing_samples"].as_u64().unwrap_or(0)));

        out.push_str("# TYPE tmb_blocks gauge\n");
        if let Some(levels) = s["blocks_by_level"].as_array() {
            for (level, count) in levels.iter().enumerate() {
                out.push_str(&format!("tmb_blocks{{level=\"{level}\"}} {}\n", count.as_u64().unwrap_or(0)));
            }
        }

        // Per-level block sample/series totals
        let empty = Vec::new();
        let blocks = s["blocks"].as_array().unwrap_or(&empty);
        for level in 0..self.cfg.compact_levels() {
            let mut total_samples = 0u64;
            let mut total_series = 0u64;
            let mut total_metrics = 0u64;
            for b in blocks {
                if b["level"].as_u64().unwrap_or(0) == level as u64 {
                    total_samples += b["num_samples"].as_u64().unwrap_or(0);
                    total_series += b["num_series"].as_u64().unwrap_or(0);
                    total_metrics += b["metrics"].as_u64().unwrap_or(0);
                }
            }
            out.push_str(&format!("tmb_block_samples{{level=\"{level}\"}} {total_samples}\n"));
            out.push_str(&format!("tmb_block_series{{level=\"{level}\"}} {total_series}\n"));
            out.push_str(&format!("tmb_block_metrics{{level=\"{level}\"}} {total_metrics}\n"));
        }
        out.push_str("# TYPE tmb_block_samples gauge\n");
        out.push_str("# TYPE tmb_block_series gauge\n");
        out.push_str("# TYPE tmb_block_metrics gauge\n");

        // WAL gauges
        out.push_str("# TYPE tmb_wal_pending_fragments gauge\n");
        out.push_str(&format!("tmb_wal_pending_fragments {}\n", wal["fragments"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_wal_next_seq gauge\n");
        out.push_str(&format!("tmb_wal_next_seq {}\n", wal["next_seq"].as_u64().unwrap_or(0)));
        out.push_str("# TYPE tmb_wal_compacted_through_seq gauge\n");
        out.push_str(&format!(
            "tmb_wal_compacted_through_seq {}\n",
            wal["compacted_through_seq"].as_u64().unwrap_or(0)
        ));
        out.push_str("# TYPE tmb_wal_shards gauge\n");
        out.push_str(&format!("tmb_wal_shards {}\n", s["wal_shards"].as_u64().unwrap_or(0)));

        // S3 latency gauges (p50/p95 from the rolling window)
        if let Some(s3) = s["s3"].as_object() {
            out.push_str("# TYPE tmb_s3_request_duration_ms gauge\n");
            for op in ["get", "put", "delete", "head"] {
                if let Some(op_stats) = s3.get(op) {
                    let p50 = op_stats["p50_ms"].as_f64().unwrap_or(0.0);
                    let p95 = op_stats["p95_ms"].as_f64().unwrap_or(0.0);
                    out.push_str(&format!("tmb_s3_request_duration_ms{{op=\"{op}\",quantile=\"0.5\"}} {p50}\n"));
                    out.push_str(&format!("tmb_s3_request_duration_ms{{op=\"{op}\",quantile=\"0.95\"}} {p95}\n"));
                }
            }
        }

        // Compaction duration gauges (p50/p95 from the rolling window, per source level)
        out.push_str("# TYPE tmb_compaction_duration_ms gauge\n");
        for (level, samples) in self.stats.compaction_duration_us.iter().enumerate() {
            let (p50_us, p95_us) = crate::metrics::percentile_pair(&samples.lock().expect("compaction latency"));
            let p50_ms = crate::metrics::round(p50_us / 1e3);
            let p95_ms = crate::metrics::round(p95_us / 1e3);
            out.push_str(&format!("tmb_compaction_duration_ms{{level=\"{level}\",quantile=\"0.5\"}} {p50_ms}\n"));
            out.push_str(&format!("tmb_compaction_duration_ms{{level=\"{level}\",quantile=\"0.95\"}} {p95_ms}\n"));
        }

        Ok(out)
    }
}

/// The response body of one Remote Read request and the trace of its last query.
#[derive(Debug, Default)]
pub struct ReadOutcome {
    pub body: Vec<u8>,
    /// The trace the `X-Tmb-*` headers report; its `encode_ms` covers the whole body.
    pub trace: QueryTrace,
}

/// Per-phase timings of one query, as `GET /-/queries` reports them.
#[derive(Debug, Default, Clone, Copy)]
struct Phases {
    catalog_ms: f64,
    /// Wall time of all block scans at once.
    scan_ms: f64,
    merge_ms: f64,
    blocks: u64,
}

/// `{name="v",job=~"x"}`, the way PromQL would spell the query.
fn matchers_string(q: &CompiledQuery) -> String {
    let matchers: Vec<String> = q.matchers.iter().map(ToString::to_string).collect();
    format!("{{{}}}", matchers.join(","))
}

/// Group commit of one shard: drain writes for `wal_interval_ms` (or `wal_max_bytes`), write one
/// fragment, and only then make the batch visible to queries and resolve the durability acks.
async fn wal_loop(server: Arc<Server>, shard: usize, mut rx: mpsc::Receiver<WriteBatch>) {
    let interval = Duration::from_millis(server.cfg.wal_interval_ms.max(1));
    loop {
        let Some(first) = rx.recv().await else { return };
        let mut batch = vec![first];
        let mut bytes = batch[0].bytes();
        let deadline = tokio::time::Instant::now() + interval;
        while bytes < server.cfg.wal_max_bytes {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(next)) => {
                    bytes += next.bytes();
                    batch.push(next);
                }
                Ok(None) | Err(_) => break,
            }
        }
        match server.commit_shard(shard, &batch).await {
            Ok(seq) => batch.into_iter().for_each(|b| {
                let _ = b.ack.send(Ok(seq));
            }),
            Err(e) => batch.into_iter().for_each(|b| {
                let _ = b.ack.send(Err(e.to_string()));
            }),
        }
    }
}

async fn flush_loop(server: Arc<Server>) {
    let period = Duration::from_secs(server.cfg.flush_interval_s.max(1));
    loop {
        tokio::time::sleep(period).await;
        if let Err(e) = server.flush().await {
            eprintln!("tmb-server: periodic flush failed: {e}");
        }
    }
}

async fn compact_loop(server: Arc<Server>) {
    let period = Duration::from_secs(server.cfg.compact_interval_s.max(1));
    loop {
        tokio::time::sleep(period).await;
        if let Err(e) = server.compact(None).await {
            eprintln!("tmb-server: periodic compaction failed: {e}");
        }
    }
}

fn now_unix_ns() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0)
}

/// Points of one in-memory buffer that match `q`, deduplicated by timestamp (last write wins).
fn collect_memtable_impl(mem: &MemTable, q: &CompiledQuery, out: &mut PointMap, include_histograms: bool) {
    for (desc, samples) in mem.iter() {
        let key = SeriesKey::from_descriptor(desc);
        let labels = key.labels();
        if !q.matches(&labels) {
            continue;
        }
        match samples {
            SeriesSamples::Float(samples) => {
                let series = out.entry(key).or_insert_with(|| PointSeries::Float(Default::default()));
                if let PointSeries::Float(series) = series {
                    for s in samples {
                        if s.timestamp_ns >= q.min_ts_ns && s.timestamp_ns <= q.max_ts_ns {
                            series.insert(s.timestamp_ns, s.value);
                        }
                    }
                }
            }
            SeriesSamples::Hist(samples) if include_histograms => {
                let series = out.entry(key).or_insert_with(|| PointSeries::Hist(Default::default()));
                if let PointSeries::Hist(series) = series {
                    for s in samples {
                        if s.timestamp_ns >= q.min_ts_ns && s.timestamp_ns <= q.max_ts_ns {
                            series.insert(s.timestamp_ns, s.clone());
                        }
                    }
                }
            }
            SeriesSamples::Exp(samples) if include_histograms => {
                let series = out.entry(key).or_insert_with(|| PointSeries::Exp(Default::default()));
                if let PointSeries::Exp(series) = series {
                    for s in samples {
                        if s.timestamp_ns >= q.min_ts_ns && s.timestamp_ns <= q.max_ts_ns {
                            series.insert(s.timestamp_ns, s.clone());
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

/// Apply a newer source over `into`: its value wins on a duplicate timestamp.
fn overlay(into: &mut PointMap, newer: PointMap) {
    for (key, points) in newer {
        match into.entry(key) {
            std::collections::btree_map::Entry::Vacant(v) => {
                v.insert(points);
            }
            std::collections::btree_map::Entry::Occupied(mut o) => o.get_mut().overlay(points),
        }
    }
}

/// Whether the error is an object a concurrent compaction already deleted.
fn is_missing_object(e: &Error) -> bool {
    matches!(
        e,
        Error::Tmb(tmb_core::TmbError::ObjectStore(object_store::Error::NotFound { .. }))
            | Error::Store(object_store::Error::NotFound { .. })
    )
}

/// Create the S3 bucket if it does not exist yet, using a raw SigV4-signed `PutBucket` over
/// plain HTTP. S3-compatible stores (RustFS, MinIO, versitygw) auto-create the bucket namespace
/// on first PUT in some configs but not others; issuing the PutBucket explicitly is idempotent
/// (409 BucketAlreadyOwnedByYou is treated as success). HTTPS endpoints are not supported here:
/// callers on HTTPS are expected to have created the bucket out of band.
pub async fn ensure_bucket(
    endpoint: &str,
    bucket: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
) -> Result<()> {
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    let base = endpoint.trim_end_matches('/');
    let without_scheme = base
        .strip_prefix("http://")
        .ok_or_else(|| Error::BadRequest(format!("ensure_bucket only supports http:// endpoints, got '{endpoint}'")))?;
    let (host, port) = match without_scheme.split_once(':') {
        Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(80)),
        None => (without_scheme.to_string(), 80),
    };
    let host_header = if port == 80 { host.clone() } else { format!("{host}:{port}") };

    let now = std::time::SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = now.as_secs() as i64;
    let (amz_date, date_stamp) = {
        // Civil-from-days algorithm to format UTC without a chrono dependency.
        let days = secs / 86400;
        let rem = secs % 86400;
        let (hour, min, sec) = (rem / 3600, (rem % 3600) / 60, rem % 60);
        let z = days + 719468;
        let era = if z >= 0 { z } else { z - 146096 } / 146097;
        let doe = (z - era * 146097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
        let y = yoe as i64 + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = if m <= 2 { y + 1 } else { y };
        (format!("{year:04}{m:02}{d:02}T{hour:02}{min:02}{sec:02}Z"), format!("{year:04}{m:02}{d:02}"))
    };

    let path = format!("/{bucket}");
    let payload_hash = "UNSIGNED-PAYLOAD";
    let canonical_headers = format!("host:{host_header}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    fn hex_encode(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    let canonical_request = format!("PUT\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", hex_encode(&Sha256::digest(canonical_request.as_bytes())));

    type HmacSha256 = Hmac<Sha256>;
    let mac = |key: &[u8], msg: &str| -> Vec<u8> {
        let mut m = <HmacSha256 as Mac>::new_from_slice(key).expect("hmac key");
        m.update(msg.as_bytes());
        m.finalize().into_bytes().to_vec()
    };
    let k_date = mac(format!("AWS4{secret_key}").as_bytes(), &date_stamp);
    let k_region = mac(&k_date, region);
    let k_service = mac(&k_region, "s3");
    let k_signing = mac(&k_service, "aws4_request");
    let signature = hex_encode(&mac(&k_signing, &string_to_sign));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    // Raw HTTP over TCP: enough for PutBucket on an http:// endpoint.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect((host.as_str(), port))
        .await
        .map_err(|e| Error::BadRequest(format!("ensure_bucket connect {host}:{port}: {e}")))?;
    let request = format!(
        "PUT {path} HTTP/1.1\r\nHost: {host_header}\r\nX-Amz-Date: {amz_date}\r\nX-Amz-Content-Sha256: {payload_hash}\r\nAuthorization: {authorization}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.map_err(Error::Io)?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.map_err(Error::Io)?;
    let status_line = String::from_utf8_lossy(&response);
    let code = status_line.split_whitespace().nth(1).unwrap_or("").to_string();
    match code.as_str() {
        "200" | "409" => Ok(()),
        _ => {
            let body = status_line.chars().take(500).collect::<String>();
            Err(Error::BadRequest(format!("ensure_bucket PUT {path} on {host_header}: HTTP {code}: {body}")))
        }
    }
}

/// The S3 (or S3-compatible) store, with the CAS preconditions the WAL and catalog depend on.
pub fn s3_store(endpoint: &str, bucket: &str, access_key: &str, secret_key: &str) -> Result<Arc<dyn ObjectStore>> {
    let region = std::env::var("TMB_S3_REGION").unwrap_or_else(|_| "us-east-1".into());
    let virtual_host = std::env::var("TMB_S3_VIRTUAL_HOST").map(|v| v == "true" || v == "1").unwrap_or(false);
    let skip_conditional_put =
        std::env::var("TMB_S3_SKIP_CONDITIONAL_PUT").map(|v| v == "true" || v == "1").unwrap_or(false);
    let mut builder = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name(bucket)
        .with_region(&region)
        .with_access_key_id(access_key)
        .with_secret_access_key(secret_key)
        .with_allow_http(true)
        .with_virtual_hosted_style_request(virtual_host);
    // versitygw/MinIO honour both: `If-None-Match: *` for PutMode::Create and
    // `If-Match: <etag>` (412 on mismatch) for PutMode::Update. Some S3-compatible
    // stores (e.g. Railway buckets) reject conditional headers; opt out via env.
    if !skip_conditional_put {
        builder = builder.with_conditional_put(S3ConditionalPut::ETagMatch);
    }
    let s3 = builder.build().map_err(|e| Error::Tmb(tmb_core::TmbError::ObjectStore(e)))?;
    Ok(Arc::new(s3))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;

    fn batch(value: f64) -> Vec<(Labels, Vec<Sample>)> {
        vec![(vec![("__name__".to_string(), "m".to_string())], vec![Sample { timestamp_ns: 1_000_000, value }])]
    }

    async fn points_of(server: &Server) -> PointMap {
        let q = CompiledQuery { matchers: Vec::new(), min_ts_ns: 0, max_ts_ns: i64::MAX };
        server
            .query(&q)
            .await
            .unwrap()
            .0
            .into_iter()
            .map(|ts| {
                let labels: Labels = ts.labels.into_iter().map(|l| (l.name, l.value)).collect();
                let desc = descriptor(&labels).unwrap();
                let samples: std::collections::BTreeMap<i64, f64> =
                    ts.samples.into_iter().map(|s| (s.timestamp * 1_000_000, s.value)).collect();
                (SeriesKey::from_descriptor(&desc), PointSeries::Float(samples))
            })
            .collect()
    }

    #[tokio::test]
    async fn discovery_includes_hot_histograms() {
        use tmb_core::{HistogramSample, MetricKind, Temporality};

        let server = Server::open(Arc::new(InMemory::new()), Config::default()).await.unwrap();
        let desc = SeriesDescriptor {
            metric_name: "hist".into(),
            unit: String::new(),
            kind: MetricKind::Histogram,
            temporality: Temporality::Unspecified,
            is_monotonic: false,
            attrs: Default::default(),
        };
        server.shards[0].state.lock().await.hot.insert_series(
            &desc,
            &SeriesSamples::Hist(vec![HistogramSample { timestamp_ns: 1_000_000, ..Default::default() }]),
        );
        let query = CompiledQuery { matchers: Vec::new(), min_ts_ns: 0, max_ts_ns: 2_000_000 };
        let found = server.discover(&query).await.unwrap();
        assert_eq!(found, vec![vec![("__name__".to_string(), "hist".to_string())]]);
    }

    /// `hot` is newer than `flushing`, so it must win an identical timestamp.
    #[tokio::test]
    async fn hot_beats_flushing_on_identical_timestamps() {
        let server = Server::open(Arc::new(InMemory::new()), Config::default()).await.unwrap();
        {
            let mut st = server.shards[0].state.lock().await;
            let mut flushing = MemTable::default();
            for (labels, samples) in batch(1.0) {
                flushing.insert(&labels, &samples);
            }
            st.flushing = Some(Arc::new(flushing));
            for (labels, samples) in batch(2.0) {
                st.hot.insert(&labels, &samples);
            }
        }
        let points = points_of(&server).await;
        let PointSeries::Float(samples) = points.values().next().expect("one series") else { panic!("float") };
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[&1_000_000].to_bits(), 2.0f64.to_bits());
    }

    /// A rolled-back flush must not revert a timestamp the newer `hot` buffer already overwrote.
    #[tokio::test]
    async fn abort_flush_keeps_hot_newer() {
        let server = Server::open(Arc::new(InMemory::new()), Config::default()).await.unwrap();
        let (labels, samples) = batch(1.0).remove(0);
        let mut snapshot = MemTable::default();
        snapshot.insert(&labels, &samples);
        let snapshot = Arc::new(snapshot);
        {
            let mut st = server.shards[0].state.lock().await;
            st.flushing = Some(snapshot.clone());
        }
        let (labels, samples) = batch(2.0).remove(0);
        server.shards[0].state.lock().await.hot.insert(&labels, &samples);
        server.abort_flush(0, &snapshot).await;
        let points = points_of(&server).await;
        let PointSeries::Float(samples) = points.values().next().expect("one series") else { panic!("float") };
        assert_eq!(samples[&1_000_000].to_bits(), 2.0f64.to_bits());
        assert_eq!(samples.len(), 1);
    }

    /// `List` of the block objects of a prefix, sorted: what a compaction leaves behind.
    async fn block_objects(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
        let mut objects: Vec<String> = store
            .list(Some(&Path::from(format!("{prefix}/blocks"))))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .unwrap();
        objects.sort();
        objects
    }

    /// A compaction must not delete an object a query that started before it can still open. The scan
    /// barrier is the whole guarantee: with a scan in flight the compaction waits, and only then do
    /// the superseded objects go (so the deletion itself still happens inside `compact()`).
    #[tokio::test]
    async fn compaction_waits_for_in_flight_scans_before_deleting() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cfg = Config { flush_interval_s: 3600, compact_interval_s: 3600, ..Config::default() };
        let server = Server::open(store.clone(), cfg).await.unwrap();
        server.start().await;
        for (ts, value) in [(1_000_000i64, 1.0f64), (2_000_000, 2.0)] {
            let (labels, _) = batch(value).remove(0);
            server.write(vec![(labels, vec![Sample { timestamp_ns: ts, value }])]).await.unwrap();
            server.flush().await.unwrap();
        }
        let objects = block_objects(&store, &server.cfg.prefix).await;
        assert_eq!(objects.iter().filter(|p| p.contains("/L0-")).count(), 2, "{objects:?}");

        let scan = server.scanning.read().await; // a Remote Read that listed before the swap
        let compactor = {
            let server = server.clone();
            tokio::spawn(async move { server.compact(Some(2)).await.map(|written| written.len()) })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!compactor.is_finished(), "the compaction deleted blocks while a scan could still open them");
        let during = block_objects(&store, &server.cfg.prefix).await;
        assert_eq!(
            during.iter().filter(|p| p.contains("/L0-")).count(),
            2,
            "superseded objects deleted while a scan was in flight: {during:?}"
        );

        drop(scan);
        assert_eq!(compactor.await.unwrap().unwrap(), 1, "one L1 block");
        let after = block_objects(&store, &server.cfg.prefix).await;
        assert_eq!(
            after.iter().filter(|p| p.contains("/L0-")).count(),
            0,
            "the L0 objects are still deleted: {after:?}"
        );
        assert_eq!(after.iter().filter(|p| p.contains("/L1-")).count(), 1, "{after:?}");
    }

    /// A series is committed by exactly one shard: the partition is what keeps the WALs independent.
    #[tokio::test]
    async fn writes_are_partitioned_by_label_hash() {
        let cfg = Config { wal_shards: 8, ..Config::default() };
        let server = Server::open(Arc::new(InMemory::new()), cfg).await.unwrap();
        server.start().await;
        let series: Vec<(Labels, Vec<Sample>)> = (0..64)
            .map(|i| {
                (
                    vec![("__name__".to_string(), "m".to_string()), ("id".to_string(), format!("s{i}"))],
                    vec![Sample { timestamp_ns: 1_000_000, value: i as f64 }],
                )
            })
            .collect();
        let touched: Vec<usize> =
            series.iter().map(|(labels, _)| (hash_labels(labels) % server.shards.len() as u64) as usize).collect();
        assert!(touched.iter().any(|s| *s > 0), "a single shard would make the partition pointless");
        server.write(series).await.unwrap();
        let mut total = 0;
        for (index, shard) in server.shards.iter().enumerate() {
            let st = shard.state.lock().await;
            assert_eq!(st.hot.samples, touched.iter().filter(|s| **s == index).count());
            total += st.hot.samples;
        }
        assert_eq!(total, 64, "every sample landed in exactly one shard");
    }

    /// List the block object paths of a store under the server prefix, sorted.
    async fn block_paths(store: &Arc<dyn ObjectStore>) -> Vec<String> {
        let mut paths: Vec<String> = store
            .list(Some(&Path::from("tmb-server/blocks")))
            .filter_map(|r| async move { r.ok().map(|m| m.location.to_string()) })
            .collect()
            .await;
        paths.sort();
        paths
    }

    /// Per-level stores: L0+L1 land on one store, L2 on another, and queries read across both.
    #[tokio::test]
    async fn per_level_stores_route_blocks_to_their_own_store() {
        let zonal: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let regional: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut stores: HashMap<String, Arc<dyn ObjectStore>> = HashMap::new();
        stores.insert("zonal".into(), zonal.clone());
        stores.insert("regional".into(), regional.clone());
        let cfg = Config {
            levels: vec![
                LevelConfig { fanin: 2, store: "zonal".into() },
                LevelConfig { fanin: 2, store: "zonal".into() },
                LevelConfig { fanin: 4, store: "regional".into() },
            ],
            flush_interval_s: 3600,
            compact_interval_s: 3600,
            ..Config::default()
        };
        let server = Server::open_multi(stores, cfg).await.unwrap();
        server.start().await;

        // Four flushes -> four L0 blocks on zonal. Each compact() call merges one fanin group per
        // level, bottom-up: call 1 takes L0 4→2 + L1 0→1, call 2 takes L0 2→0 + L1 2→0 + L2 0→1.
        for value in [1.0f64, 2.0, 3.0, 4.0] {
            let (labels, _) = batch(value).remove(0);
            server.write(vec![(labels, vec![Sample { timestamp_ns: 1_000_000, value }])]).await.unwrap();
            server.flush().await.unwrap();
        }
        server.compact(Some(2)).await.unwrap();
        server.compact(Some(2)).await.unwrap();

        let zonal_blocks = block_paths(&zonal).await;
        let regional_blocks = block_paths(&regional).await;
        // L0 and L1 were compacted away; the single L2 block lives on regional, not zonal.
        assert!(!zonal_blocks.iter().any(|p| p.contains("/L2-")), "L2 must not be on zonal: {zonal_blocks:?}");
        assert_eq!(
            regional_blocks.iter().filter(|p| p.contains("/L2-")).count(),
            1,
            "L2 block lands on regional: {regional_blocks:?}"
        );
        // WAL and catalog stay on the L0 store (zonal).
        assert!(zonal.list(Some(&Path::from("tmb-server/wal"))).next().await.is_some(), "WAL on zonal");

        // The data is still readable across both stores.
        let points = points_of(&server).await;
        assert_eq!(points.len(), 1, "one series readable across stores");
    }
}
