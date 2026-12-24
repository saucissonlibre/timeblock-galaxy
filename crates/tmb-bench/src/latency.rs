//! `LatencyObjectStore`: adds simulated S3 time-to-first-byte and per-stream bandwidth to any store.
//!
//! Each request sleeps on its own (`tokio::time::sleep`, no lock), so concurrent GETs overlap like real S3.
//! Put it UNDER `CountingObjectStore` so the spy's coalesced `get_ranges` fan out through it concurrently.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, RenameOptions, Result,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LatencyProfile {
    /// Raw loopback `versitygw`, nothing added.
    Local,
    /// AWS S3 Express One Zone, same AZ.
    Zonal,
    /// AWS S3 Standard, same region.
    Regional,
}

pub const ALL_PROFILES: [LatencyProfile; 3] = [LatencyProfile::Local, LatencyProfile::Zonal, LatencyProfile::Regional];

impl LatencyProfile {
    pub fn name(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Zonal => "zonal",
            Self::Regional => "regional",
        }
    }

    pub fn title(self) -> &'static str {
        match self {
            Self::Local => "Local",
            Self::Zonal => "Zonal",
            Self::Regional => "Regional",
        }
    }

    pub fn ttfb_ms(self) -> f64 {
        match self {
            Self::Local => 0.0,
            Self::Zonal => 3.0,
            Self::Regional => 25.0,
        }
    }

    /// Per request stream; `None` = unlimited.
    pub fn bandwidth_mib_s(self) -> Option<f64> {
        match self {
            Self::Local => None,
            Self::Zonal => Some(250.0),
            Self::Regional => Some(100.0),
        }
    }

    pub fn description(self) -> String {
        match (self, self.bandwidth_mib_s()) {
            (Self::Local, _) => "raw loopback versitygw, nothing added".into(),
            (_, Some(bw)) => format!("{} ms TTFB, {bw} MiB/s per stream", self.ttfb_ms()),
            (_, None) => format!("{} ms TTFB, unlimited bandwidth", self.ttfb_ms()),
        }
    }

    /// Simulated time for one request returning `bytes`.
    pub fn delay(self, bytes: u64) -> Duration {
        let transfer = self.bandwidth_mib_s().map_or(0.0, |bw| bytes as f64 / (bw * (1 << 20) as f64));
        Duration::from_secs_f64(self.ttfb_ms() / 1e3 + transfer)
    }
}

impl FromStr for LatencyProfile {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, String> {
        ALL_PROFILES
            .into_iter()
            .find(|p| p.name() == s.trim())
            .ok_or_else(|| format!("unknown profile {s:?}, expected local|zonal|regional"))
    }
}

#[derive(Debug, Clone)]
pub struct LatencyObjectStore {
    inner: Arc<dyn ObjectStore>,
    profile: LatencyProfile,
}

impl LatencyObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, profile: LatencyProfile) -> Self {
        Self { inner, profile }
    }

    async fn wait(&self, bytes: u64) {
        let d = self.profile.delay(bytes);
        if !d.is_zero() {
            tokio::time::sleep(d).await;
        }
    }

    /// Delays the first poll of `inner` by one TTFB.
    fn delayed_list(&self, inner: BoxStream<'static, Result<ObjectMeta>>) -> BoxStream<'static, Result<ObjectMeta>> {
        let d = self.profile.delay(0);
        futures::stream::once(async move {
            if !d.is_zero() {
                tokio::time::sleep(d).await;
            }
            inner
        })
        .flatten()
        .boxed()
    }
}

impl fmt::Display for LatencyObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Latency({}, {})", self.profile.name(), self.inner)
    }
}

#[async_trait]
impl ObjectStore for LatencyObjectStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        let r = self.inner.get_opts(location, options).await?;
        self.wait(if head { 0 } else { r.range.end - r.range.start }).await;
        Ok(r)
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.delayed_list(self.inner.list(prefix))
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        self.delayed_list(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.wait(0).await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Paused tokio clock: timers auto-advance, so timings are exact and immune to CPU load.
    use tokio::time::Instant;

    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;
    use tmb_core::CountingObjectStore;

    async fn store(profile: LatencyProfile) -> (CountingObjectStore, Path) {
        let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let p = Path::from("x");
        raw.put(&p, vec![1u8; 16 << 20].into()).await.unwrap();
        (CountingObjectStore::new(Arc::new(LatencyObjectStore::new(raw, profile))), p)
    }

    #[test]
    fn profiles_parse_and_describe() {
        assert_eq!("zonal".parse::<LatencyProfile>().unwrap(), LatencyProfile::Zonal);
        assert!("x".parse::<LatencyProfile>().is_err());
        assert_eq!(LatencyProfile::Zonal.description(), "3 ms TTFB, 250 MiB/s per stream");
        assert_eq!(LatencyProfile::Local.delay(1 << 30), Duration::ZERO);
        assert!((LatencyProfile::Regional.delay(100 << 20).as_secs_f64() - 1.025).abs() < 1e-6);
    }

    #[tokio::test(start_paused = true)]
    async fn single_request_adds_ttfb_and_transfer() {
        let (s, p) = store(LatencyProfile::Regional).await;
        // 25 ms TTFB + 5 MiB at 100 MiB/s = 75 ms.
        let t = Instant::now();
        assert_eq!(s.get_range(&p, 0..(5 << 20)).await.unwrap().len(), 5 << 20);
        let el = t.elapsed();
        assert!(el >= Duration::from_millis(75) && el < Duration::from_millis(80), "{el:?}");
        // HEAD pays TTFB only.
        let t = Instant::now();
        s.head(&p).await.unwrap();
        let el = t.elapsed();
        assert!(el >= Duration::from_millis(25) && el < Duration::from_millis(30), "{el:?}");
        // LIST pays TTFB before the first item.
        let t = Instant::now();
        assert_eq!(s.list(None).count().await, 1);
        assert!(t.elapsed() >= Duration::from_millis(25));
        assert_eq!(s.snapshot().list_calls, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_requests_overlap() {
        let (s, p) = store(LatencyProfile::Regional).await;
        // 6 concurrent tiny range GETs: sequential would be >= 150 ms.
        let t = Instant::now();
        let gets = (0..6u64).map(|i| s.get_range(&p, i * 10..i * 10 + 5));
        futures::future::try_join_all(gets).await.unwrap();
        let el = t.elapsed();
        assert!(el < Duration::from_millis(30), "get_range serialized: {el:?}");

        // 6 ranges 2 MiB apart -> 6 coalesced GETs that the spy's get_ranges must fan out concurrently.
        s.reset();
        let ranges: Vec<_> = (0..6u64).map(|i| (i * (2 << 20))..(i * (2 << 20) + 5)).collect();
        let t = Instant::now();
        let got = s.get_ranges(&p, &ranges).await.unwrap();
        let el = t.elapsed();
        assert_eq!(got.len(), 6);
        assert_eq!(s.snapshot().get_range_calls, 6);
        assert!(el >= Duration::from_millis(25) && el < Duration::from_millis(30), "get_ranges serialized: {el:?}");
    }
}
