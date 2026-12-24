//! `CountingObjectStore`: counts requests and bytes against any inner store.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    coalesce_ranges, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result, OBJECT_STORE_COALESCE_DEFAULT,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub get_calls: u64,
    pub get_range_calls: u64,
    pub head_calls: u64,
    pub list_calls: u64,
    pub put_calls: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

impl Snapshot {
    /// Total GET requests (full + ranged).
    pub fn gets(&self) -> u64 {
        self.get_calls + self.get_range_calls
    }
}

#[derive(Debug, Default)]
struct Counters {
    get_calls: AtomicU64,
    get_range_calls: AtomicU64,
    head_calls: AtomicU64,
    list_calls: AtomicU64,
    put_calls: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    c: Arc<Counters>,
}

impl CountingObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner, c: Arc::default() }
    }

    pub fn snapshot(&self) -> Snapshot {
        let c = &self.c;
        Snapshot {
            get_calls: c.get_calls.load(Relaxed),
            get_range_calls: c.get_range_calls.load(Relaxed),
            head_calls: c.head_calls.load(Relaxed),
            list_calls: c.list_calls.load(Relaxed),
            put_calls: c.put_calls.load(Relaxed),
            bytes_read: c.bytes_read.load(Relaxed),
            bytes_written: c.bytes_written.load(Relaxed),
        }
    }

    pub fn reset(&self) {
        let c = &self.c;
        for a in [
            &c.get_calls,
            &c.get_range_calls,
            &c.head_calls,
            &c.list_calls,
            &c.put_calls,
            &c.bytes_read,
            &c.bytes_written,
        ] {
            a.store(0, Relaxed);
        }
    }
}

impl fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counting({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.c.put_calls.fetch_add(1, Relaxed);
        self.c.bytes_written.fetch_add(payload.content_length() as u64, Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        // shortcut: multipart parts are not counted, upgrade if benchmarks upload > 5 GiB objects.
        self.c.put_calls.fetch_add(1, Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let (head, ranged) = (options.head, options.range.is_some());
        let r = self.inner.get_opts(location, options).await?;
        if head {
            self.c.head_calls.fetch_add(1, Relaxed);
        } else {
            let calls = if ranged { &self.c.get_range_calls } else { &self.c.get_calls };
            calls.fetch_add(1, Relaxed);
            self.c.bytes_read.fetch_add(r.range.end - r.range.start, Relaxed);
        }
        Ok(r)
    }

    /// Coalesces like `AmazonS3` (1 MiB gap) so every store is measured in real HTTP range GETs.
    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        coalesce_ranges(
            ranges,
            |r| async move {
                let opts = GetOptions::new().with_range(Some(r));
                self.get_opts(location, opts).await?.bytes().await
            },
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    // One LIST call per listing (pagination inside the stream is not counted separately).
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.c.list_calls.fetch_add(1, Relaxed);
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        self.c.list_calls.fetch_add(1, Relaxed);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.c.list_calls.fetch_add(1, Relaxed);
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
    use futures::StreamExt;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;

    #[tokio::test]
    async fn counts_requests_and_bytes() {
        let s = CountingObjectStore::new(Arc::new(InMemory::new()));
        let p = Path::from("x");
        s.put(&p, vec![7u8; 4 << 20].into()).await.unwrap();
        s.get(&p).await.unwrap().bytes().await.unwrap();
        s.get_range(&p, 10..20).await.unwrap();
        s.head(&p).await.unwrap();
        // 3 ranges: first two within 1 MiB coalesce, third is 3 MiB away.
        let got = s.get_ranges(&p, &[0..10, 100..200, (3 << 20)..(3 << 20) + 5]).await.unwrap();
        assert_eq!(got[1].len(), 100);
        let _ = s.list(None).count().await;
        let _ = s.list_with_offset(None, &Path::from("a")).count().await;
        s.list_with_delimiter(None).await.unwrap();
        assert_eq!(
            s.snapshot(),
            Snapshot {
                get_calls: 1,
                get_range_calls: 3,
                head_calls: 1,
                list_calls: 3,
                put_calls: 1,
                bytes_read: (4 << 20) + 10 + 200 + 5,
                bytes_written: 4 << 20,
            }
        );
        s.reset();
        assert_eq!(s.snapshot(), Snapshot::default());
    }
}
