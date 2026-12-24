//! Immutable block catalog: which `.tmb` blocks are live, and at what level.
//!
//! The only implementation for now is [`S3ManifestCatalog`], a single CAS-updated
//! `<prefix>/blocks/MANIFEST.json`; the trait keeps the flusher, compactor and query path free of
//! that choice so a transactional catalog can replace it later.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// CAS attempts per catalog write. Every flush and every compaction of every WAL shard appends to
/// the same manifest, so contention is normal rather than exceptional.
const CAS_RETRIES: usize = 64;

/// One live `.tmb` block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockEntry {
    pub id: u64,
    /// Object path of the block.
    pub path: String,
    /// `0` = flushed (L0), `1` = compacted (L1), `2` = re-compacted (L2).
    pub level: u8,
    /// Logical name of the store this block lives on (key into `Config::stores`).
    /// Empty on blocks written before per-level stores existed: the read path then resolves the
    /// store from `level` via the config.
    #[serde(default)]
    pub store: String,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub num_series: u64,
    pub num_samples: u64,
    pub metrics: Vec<String>,
}

impl BlockEntry {
    /// Whether the block can hold a sample in `[min_ns, max_ns]` of one of `metrics` (`None` = any).
    pub fn overlaps(&self, min_ns: i64, max_ns: i64, metrics: Option<&[String]>) -> bool {
        self.min_ts_ns <= max_ns
            && min_ns <= self.max_ts_ns
            && metrics.is_none_or(|ms| ms.iter().any(|m| self.metrics.contains(m)))
    }
}

/// The catalog the flusher, compactor and query path talk to.
#[async_trait]
pub trait BlockCatalog: Send + Sync {
    /// Every live block, in ascending `id` order.
    async fn list_blocks(&self) -> Result<Vec<BlockEntry>>;
    /// Blocks that can hold a sample in `[min_ns, max_ns]` for one of `metrics` (`None` = any).
    async fn list_overlapping(&self, min_ns: i64, max_ns: i64, metrics: Option<&[String]>) -> Result<Vec<BlockEntry>>;
    /// Publish a block that is already uploaded: it becomes visible to queries.
    async fn register_block(&self, entry: BlockEntry) -> Result<()>;
    /// Atomically drop `superseded` and publish `new_block`.
    async fn swap_compacted(&self, superseded: &[u64], new_block: BlockEntry) -> Result<()>;
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Manifest {
    #[serde(default)]
    blocks: Vec<BlockEntry>,
}

/// `<prefix>/blocks/MANIFEST.json` behind S3 `If-Match` CAS (`S3ConditionalPut::ETagMatch`), with a
/// short-lived in-memory copy so a burst of queries costs one S3 GET instead of one per query.
///
/// The cache is refreshed by this process's own writes (a flush or compaction is visible at once)
/// and expires after `cache_ttl`, so a block another process published shows up within that window.
/// `cache_ttl == 0` disables the cache: use it when a second writer shares the prefix.
pub struct S3ManifestCatalog {
    store: Arc<dyn ObjectStore>,
    path: Path,
    cache_ttl: Duration,
    cache: RwLock<Option<(Instant, Vec<BlockEntry>)>>,
    /// A manifest with blocks has been read or written by this process. From then on a missing
    /// manifest is a fault, not an empty store.
    published: AtomicBool,
}

impl S3ManifestCatalog {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str, cache_ttl: Duration) -> Self {
        Self {
            store,
            path: Path::from(format!("{prefix}/blocks/MANIFEST.json")),
            cache_ttl,
            cache: RwLock::new(None),
            published: AtomicBool::new(false),
        }
    }

    /// The cached blocks, when the copy is still fresh.
    fn cached(&self) -> Option<Vec<BlockEntry>> {
        if self.cache_ttl.is_zero() {
            return None;
        }
        let cache = self.cache.read().expect("catalog cache");
        let (at, blocks) = cache.as_ref()?;
        (at.elapsed() < self.cache_ttl).then(|| blocks.clone())
    }

    /// Remember the manifest this process just read or wrote.
    fn remember(&self, blocks: &[BlockEntry]) {
        if !blocks.is_empty() {
            self.published.store(true, Ordering::Relaxed);
        }
        if !self.cache_ttl.is_zero() {
            *self.cache.write().expect("catalog cache") = Some((Instant::now(), blocks.to_vec()));
        }
    }

    /// Read-modify-CAS-write the manifest; `f` must be idempotent (it is re-run on contention).
    ///
    /// A lost CAS backs off for a few hundred microseconds before reloading, so eight shards
    /// flushing at once make progress instead of reliving the same collision.
    async fn update(&self, f: impl Fn(&mut Manifest) -> Result<()>) -> Result<Manifest> {
        for attempt in 0..CAS_RETRIES {
            let (mut manifest, etag) = match self.store.get(&self.path).await {
                Ok(r) => {
                    let etag = r.meta.e_tag.clone();
                    (serde_json::from_slice(&r.bytes().await?)?, etag)
                }
                Err(object_store::Error::NotFound { .. }) => (Manifest::default(), None),
                Err(e) => return Err(e.into()),
            };
            f(&mut manifest)?;
            manifest.blocks.sort_by_key(|b| b.id);
            let body = serde_json::to_vec_pretty(&manifest)?;
            let mode = match etag {
                Some(e_tag) => PutMode::Update(UpdateVersion { e_tag: Some(e_tag), version: None }),
                None => PutMode::Create,
            };
            match self.store.put_opts(&self.path, body.into(), PutOptions { mode, ..Default::default() }).await {
                Ok(_) => {
                    self.remember(&manifest.blocks);
                    return Ok(manifest);
                }
                // Someone else won the CAS (or the object appeared/vanished): reload and retry.
                Err(
                    object_store::Error::Precondition { .. }
                    | object_store::Error::AlreadyExists { .. }
                    | object_store::Error::NotFound { .. },
                ) => {
                    tokio::time::sleep(backoff(attempt)).await;
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(Error::Cas(format!("catalog retries exhausted on {}", self.path)))
    }
}

/// A short, jittered pause so contending shards do not reload in lockstep.
fn backoff(attempt: usize) -> Duration {
    if attempt < 2 {
        return Duration::ZERO;
    }
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.subsec_nanos()).unwrap_or(0);
    Duration::from_micros(u64::from(nanos % 500) + 50 * attempt as u64)
}

#[async_trait]
impl BlockCatalog for S3ManifestCatalog {
    async fn list_blocks(&self) -> Result<Vec<BlockEntry>> {
        if let Some(blocks) = self.cached() {
            return Ok(blocks);
        }
        match self.store.get(&self.path).await {
            Ok(r) => {
                let manifest: Manifest = serde_json::from_slice(&r.bytes().await?)?;
                self.remember(&manifest.blocks);
                Ok(manifest.blocks)
            }
            // A prefix that never published a manifest is simply empty. One whose manifest has gone
            // missing must not answer "no blocks": that turns every query into a silently empty
            // result instead of a visible failure, and a wrong answer is worse than an error.
            // `published` is per process, so a restart onto a prefix whose manifest was lost still
            // reads as empty; that is one startup query away from being obvious, unlike a mid-run
            // empty answer that a client cannot tell apart from real data.
            Err(object_store::Error::NotFound { .. }) if !self.published.load(Ordering::Relaxed) => Ok(Vec::new()),
            Err(e) => {
                eprintln!(
                    "tmb-server: block manifest {} is gone ({e}): refusing to report an empty catalog",
                    self.path
                );
                Err(e.into())
            }
        }
    }

    async fn list_overlapping(&self, min_ns: i64, max_ns: i64, metrics: Option<&[String]>) -> Result<Vec<BlockEntry>> {
        Ok(self.list_blocks().await?.into_iter().filter(|b| b.overlaps(min_ns, max_ns, metrics)).collect())
    }

    async fn register_block(&self, entry: BlockEntry) -> Result<()> {
        self.update(|m| {
            m.blocks.push(entry.clone());
            Ok(())
        })
        .await?;
        Ok(())
    }

    async fn swap_compacted(&self, superseded: &[u64], new_block: BlockEntry) -> Result<()> {
        self.update(|m| {
            for id in superseded {
                let Some(i) = m.blocks.iter().position(|b| b.id == *id) else {
                    return Err(Error::BadRequest(format!("compacted block {id} is not in the catalog")));
                };
                m.blocks.remove(i);
            }
            m.blocks.push(new_block.clone());
            Ok(())
        })
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use tmb_core::CountingObjectStore;

    fn entry(id: u64, level: u8) -> BlockEntry {
        BlockEntry {
            id,
            path: format!("t/blocks/L{level}-{id}.tmb"),
            level,
            store: String::new(),
            min_ts_ns: 0,
            max_ts_ns: 1_000,
            num_series: 1,
            num_samples: 1,
            metrics: vec!["m".into()],
        }
    }

    fn catalog(store: CountingObjectStore, cache_ttl: Duration) -> S3ManifestCatalog {
        S3ManifestCatalog::new(Arc::new(store), "t", cache_ttl)
    }

    /// Repeated queries must not cost one catalog GET each, and this process's own writes must be
    /// visible immediately rather than after the TTL.
    #[tokio::test]
    async fn cache_serves_repeated_listings_and_tracks_own_writes() {
        let store = CountingObjectStore::new(Arc::new(InMemory::new()));
        let catalog = catalog(store.clone(), Duration::from_secs(60));
        catalog.register_block(entry(1, 0)).await.unwrap();
        // The write primed the cache: neither listing touches S3.
        store.reset();
        assert_eq!(catalog.list_overlapping(0, 1_000, None).await.unwrap().len(), 1);
        assert_eq!(catalog.list_blocks().await.unwrap().len(), 1);
        assert_eq!(store.snapshot().gets(), 0);

        // register_block refreshes the cache, so the new block is visible with no GET either.
        catalog.register_block(entry(2, 0)).await.unwrap();
        store.reset();
        assert_eq!(catalog.list_blocks().await.unwrap().len(), 2);
        assert_eq!(store.snapshot().gets(), 0);

        // So does swap_compacted.
        catalog.swap_compacted(&[1, 2], entry(3, 1)).await.unwrap();
        store.reset();
        let blocks = catalog.list_blocks().await.unwrap();
        assert_eq!(blocks.len(), 1);
        assert_eq!((blocks[0].id, blocks[0].level), (3, 1));
        assert_eq!(store.snapshot().gets(), 0);
        // A listing that matches nothing still reads the (cached) catalog, never S3.
        assert!(catalog.list_overlapping(2_000, 3_000, None).await.unwrap().is_empty());
        assert_eq!(store.snapshot().gets(), 0);
    }

    /// A stale copy expires, and `0 ms` means "always read S3".
    #[tokio::test]
    async fn cache_expires_and_can_be_disabled() {
        let store = CountingObjectStore::new(Arc::new(InMemory::new()));
        let cached = catalog(store.clone(), Duration::from_millis(1));
        cached.register_block(entry(1, 0)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        store.reset();
        assert_eq!(cached.list_blocks().await.unwrap().len(), 1);
        assert_eq!(store.snapshot().gets(), 1, "an expired cache must reload");

        let uncached = catalog(store.clone(), Duration::ZERO);
        uncached.register_block(entry(2, 0)).await.unwrap();
        store.reset();
        // Both writes published block 1 and 2 to the same manifest.
        assert_eq!(uncached.list_blocks().await.unwrap().len(), 2);
        assert_eq!(uncached.list_blocks().await.unwrap().len(), 2);
        assert_eq!(store.snapshot().gets(), 2);
    }

    /// A prefix that never published a manifest is empty, not broken.
    #[tokio::test]
    async fn a_prefix_without_a_manifest_is_empty() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = S3ManifestCatalog::new(store, "fresh", Duration::ZERO);
        assert!(catalog.list_blocks().await.unwrap().is_empty());
        assert!(catalog.list_overlapping(0, 1_000, None).await.unwrap().is_empty());
    }

    /// A manifest that was published and then vanished must be an error, never an empty catalog:
    /// "no blocks" is what turns a client's query into a silently empty, wrong answer.
    #[tokio::test]
    async fn a_lost_manifest_is_an_error_not_an_empty_catalog() {
        let store = Arc::new(InMemory::new());
        let catalog = S3ManifestCatalog::new(store.clone(), "t", Duration::ZERO);
        catalog.register_block(entry(1, 0)).await.unwrap();
        store.delete(&Path::from("t/blocks/MANIFEST.json")).await.unwrap();
        let error = catalog.list_blocks().await.expect_err("a lost manifest read as an empty store");
        assert!(matches!(error, Error::Store(object_store::Error::NotFound { .. })), "{error:?}");
        assert!(catalog.list_overlapping(0, 1_000, None).await.is_err());
    }
}
