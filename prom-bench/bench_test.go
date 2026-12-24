package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"sort"
	"sync"
	"testing"
	"time"

	pq_storage "github.com/prometheus-community/parquet-common/storage"
	prom_storage "github.com/prometheus/prometheus/storage"
	"github.com/thanos-io/objstore"
)

func TestCountingLatencyBucketCountsAndOverlaps(t *testing.T) {
	raw := objstore.NewInMemBucket()
	ctx := context.Background()
	if err := raw.Upload(ctx, "obj", bytes.NewReader([]byte("0123456789"))); err != nil {
		t.Fatal(err)
	}
	cbkt := NewCountingLatencyBucket(raw, ProfileRegional)

	// Sequential counts: HEAD, LIST, GET, GET_RANGE.
	if _, err := cbkt.Attributes(ctx, "obj"); err != nil {
		t.Fatal(err)
	}
	if err := cbkt.Iter(ctx, "", func(string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	rc, err := cbkt.Get(ctx, "obj")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rc); err != nil {
		t.Fatal(err)
	}
	_ = rc.Close()
	rc, err = cbkt.GetRange(ctx, "obj", 2, 4)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := io.ReadFull(rc, make([]byte, 4))
	_ = rc.Close()
	if n != 4 {
		t.Fatalf("read %d bytes, want 4", n)
	}
	snap := cbkt.Snapshot()
	// GETs counts full + ranged.
	if snap.Gets != 2 || snap.Heads != 1 || snap.Lists != 1 || snap.Bytes != 14 {
		t.Fatalf("snapshot %+v, want gets=2 heads=1 lists=1 bytes=14", snap)
	}

	// Concurrent requests overlap: 8 × regional TTFB sequentially = 200 ms, overlapped < 100 ms.
	cbkt.ResetCounters()
	var wg sync.WaitGroup
	start := time.Now()
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rc, err := cbkt.GetRange(ctx, "obj", 0, 1)
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := io.ReadAll(rc); err != nil {
				t.Error(err)
			}
			_ = rc.Close()
		}()
	}
	wg.Wait()
	el := time.Since(start)
	if el >= 8*ProfileRegional.TTFB {
		t.Fatalf("concurrent GetRanges serialized: %v", el)
	}
	if s := cbkt.Snapshot(); s.Gets != 8 || s.Bytes != 8 {
		t.Fatalf("snapshot %+v, want gets=8 bytes=8", s)
	}
}

// Small-buffer reads must pay the transfer delay exactly once per request, not once per
// Read call: 8 MiB in 4 KiB chunks would need ~2000 timer wakeups with per-Read sleeps.
func TestLatencyReaderSmallBufferReadsDoNotInflateLatency(t *testing.T) {
	raw := objstore.NewInMemBucket()
	ctx := context.Background()
	payload := make([]byte, 8<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	if err := raw.Upload(ctx, "big", bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	cbkt := NewCountingLatencyBucket(raw, ProfileRegional)

	start := time.Now()
	rc, err := cbkt.Get(ctx, "big")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4<<10)
	for {
		if _, err := rc.Read(buf); err != nil {
			if err != io.EOF {
				t.Fatal(err)
			}
			break
		}
	}
	_ = rc.Close()
	el := time.Since(start)

	ideal := ProfileRegional.TTFB + time.Duration(float64(len(payload))/ProfileRegional.BWPerSec*float64(time.Second))
	// One TTFB + one transfer sleep + generous scheduling headroom. Per-Read sleeping
	// would add ~2000 timer wakeups (~200+ ms) and blow well past this bound.
	if el > ideal+20*time.Millisecond {
		t.Fatalf("small-buffer reads inflated latency: %v (ideal %v)", el, ideal)
	}
	if s := cbkt.Snapshot(); s.Gets != 1 || s.Bytes != uint64(len(payload)) {
		t.Fatalf("snapshot %+v, want gets=1 bytes=%d", s, len(payload))
	}
}

func TestPercentileSortsUnsortedInput(t *testing.T) {
	lats := []float64{37.8, 25.3, 36.5, 8.3, 11.6, 45.0, 3.0, 19.9}
	p50 := percentile(lats, 0.50)
	p95 := percentile(lats, 0.95)
	if p50 > p95 {
		t.Fatalf("p50 %v > p95 %v on unsorted input", p50, p95)
	}
	sorted := append([]float64(nil), lats...)
	sort.Float64s(sorted)
	if p50 != sorted[len(sorted)/2] {
		t.Fatalf("p50 %v, want %v", p50, sorted[len(sorted)/2])
	}
	if p95 != sorted[len(sorted)-1] {
		t.Fatalf("p95 %v, want %v", p95, sorted[len(sorted)-1])
	}
	if got := percentile(nil, 0.5); got != 0 {
		t.Fatalf("empty slice p50 = %v, want 0", got)
	}
}

// serialBucket serializes Uploads: InMemBucket.Upload holds its lock while draining the
// conversion pipe, which deadlocks when two shard files upload concurrently.
type serialBucket struct {
	objstore.Bucket
	mu sync.Mutex
}

func (b *serialBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	// Drain BEFORE locking: InMemBucket.Upload holds its own lock while reading the
	// conversion pipe, so draining under b.mu could AB-BA with the concurrent
	// labels/chunks pipe uploads.
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Bucket.Upload(ctx, name, bytes.NewReader(data), opts...)
}

// Small-scale TSDB ↔ parquet-common digest equivalence over an in-memory bucket
// (no S3 needed): all 11 upstream cases must match bit-for-bit.
func TestSmallScaleTSDBParquetDigestEquivalence(t *testing.T) {
	ctx := context.Background()
	cfg := FixtureConfig{Metrics: 5, Instances: 2, Regions: 5, Zones: 1, Services: 20, Environments: 3, SamplesPerSeries: 3, StepMs: 15_000}

	db, block, _, err := buildTSDB(ctx, t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	q, err := db.Querier(block.MinTime(), int64(1)<<62)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()

	bkt := &serialBucket{Bucket: objstore.NewInMemBucket()}
	if err := convertToParquet(ctx, bkt, block, block.MinTime(), block.MaxTime(), "shard-test"); err != nil {
		t.Fatal(err)
	}
	shard, err := openShard(ctx, bkt, "shard-test")
	if err != nil {
		t.Fatal(err)
	}
	defer shard.Close()
	qble, err := newQueryable(shard)
	if err != nil {
		t.Fatal(err)
	}
	pq, err := qble.Querier(block.MinTime(), int64(1)<<62)
	if err != nil {
		t.Fatal(err)
	}
	defer pq.Close()

	for _, c := range BenchmarkCases() {
		want, err := digestSeriesSet(q.Select(ctx, true, &prom_storage.SelectHints{Start: block.MinTime(), End: block.MaxTime()}, c.Matchers...))
		if err != nil {
			t.Fatalf("tsdb %s: %v", c.Name, err)
		}
		got, err := parquetDigest(ctx, pq, block.MinTime(), int64(1)<<62, c)
		if err != nil {
			t.Fatalf("parquet %s: %v", c.Name, err)
		}
		if got != want {
			t.Errorf("%s digest mismatch:\n tsdb    %+v\n parquet %+v", c.Name, want, got)
		}
	}

	// The single-series case is exactly 1 series at full scale; sanity-check the
	// fixture math directly instead.
	if v := SampleValue(0, 2); v != BaseValue(0)+0.5+float64(splitmix64(uint64(0)*1_000_003+2+42)&0x3FF)/1024.0 {
		t.Fatalf("SampleValue formula drifted: %v", v)
	}
}

// Compile-time interface checks.
var (
	_ objstore.Bucket         = (*CountingLatencyBucket)(nil)
	_ pq_storage.ParquetShard = (*pq_storage.ParquetShardOpener)(nil)
)
