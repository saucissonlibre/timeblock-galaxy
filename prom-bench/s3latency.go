package main

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/thanos-io/objstore"
)

// S3 latency profiles, identical to the Rust LatencyProfile models:
// concurrent requests overlap (each request sleeps on its own goroutine, no lock).
type Profile struct {
	Name     string
	TTFB     time.Duration
	BWPerSec float64 // bytes/sec; 0 = unlimited
}

var (
	ProfileLocal    = Profile{Name: "local", TTFB: 0}
	ProfileZonal    = Profile{Name: "zonal", TTFB: 3 * time.Millisecond, BWPerSec: 250.0 * (1 << 20)}
	ProfileRegional = Profile{Name: "regional", TTFB: 25 * time.Millisecond, BWPerSec: 100.0 * (1 << 20)}
)

func Profiles(names []string) ([]Profile, error) {
	var out []Profile
	for _, n := range names {
		switch n {
		case "local":
			out = append(out, ProfileLocal)
		case "zonal":
			out = append(out, ProfileZonal)
		case "regional":
			out = append(out, ProfileRegional)
		default:
			return nil, fmt.Errorf("unknown profile %q, expected local|zonal|regional", n)
		}
	}
	return out, nil
}

// LatencySnapshot is one measurement's request/byte counters.
type LatencySnapshot struct {
	Gets, Heads, Lists, Bytes uint64
}

// CountingLatencyBucket wraps an objstore.Bucket (the thanos-io/objstore/providers/s3
// bucket), counts Get/GetRange/HEAD/LIST/bytes and adds the profile's simulated latency:
// one TTFB sleep per request (in Get/GetRange/Attributes/Iter) and one transfer sleep of
// bytesRead / BWPerSec per request (charged once at io.EOF or Close). Lock-free: each
// request sleeps inside its own reader/goroutine so concurrent requests overlap.
type CountingLatencyBucket struct {
	objstore.Bucket
	profile Profile

	nGet, nGetRange, nHead, nList, nBytes atomic.Int64
}

func NewCountingLatencyBucket(bkt objstore.Bucket, p Profile) *CountingLatencyBucket {
	return &CountingLatencyBucket{Bucket: bkt, profile: p}
}

func (b *CountingLatencyBucket) Snapshot() LatencySnapshot {
	return LatencySnapshot{
		Gets:  uint64(b.nGet.Load()) + uint64(b.nGetRange.Load()),
		Heads: uint64(b.nHead.Load()),
		Lists: uint64(b.nList.Load()),
		Bytes: uint64(b.nBytes.Load()),
	}
}

func (b *CountingLatencyBucket) ResetCounters() {
	b.nGet.Store(0)
	b.nGetRange.Store(0)
	b.nHead.Store(0)
	b.nList.Store(0)
	b.nBytes.Store(0)
}

func (b *CountingLatencyBucket) sleep(bytes int64) {
	if b.profile.TTFB > 0 {
		time.Sleep(b.profile.TTFB)
	}
	if b.profile.BWPerSec > 0 && bytes > 0 {
		time.Sleep(time.Duration(float64(bytes) / b.profile.BWPerSec * float64(time.Second)))
	}
}

// latencyReader accumulates bytes across Read calls and charges the profile's transfer
// delay exactly once — on io.EOF or Close, whichever comes first — so small-buffer reads
// never pay per-Read timer wakeups.
type latencyReader struct {
	io.ReadCloser
	b       *CountingLatencyBucket
	bytes   int64
	nBytes  *atomic.Int64
	charged bool
}

func (r *latencyReader) charge() {
	if r.charged {
		return
	}
	r.charged = true
	if r.b.profile.BWPerSec > 0 && r.bytes > 0 {
		time.Sleep(time.Duration(float64(r.bytes) / r.b.profile.BWPerSec * float64(time.Second)))
	}
	r.nBytes.Add(r.bytes)
}

func (r *latencyReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.bytes += int64(n)
	if err == io.EOF {
		r.charge()
	}
	return n, err
}

func (r *latencyReader) Close() error {
	r.charge()
	return r.ReadCloser.Close()
}

func (b *CountingLatencyBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	b.nGet.Add(1)
	b.sleep(0)
	rc, err := b.Bucket.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	return &latencyReader{ReadCloser: rc, b: b, nBytes: &b.nBytes}, nil
}

func (b *CountingLatencyBucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	b.nGetRange.Add(1)
	b.sleep(0)
	rc, err := b.Bucket.GetRange(ctx, name, off, length)
	if err != nil {
		return nil, err
	}
	return &latencyReader{ReadCloser: rc, b: b, nBytes: &b.nBytes}, nil
}

func (b *CountingLatencyBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	b.nHead.Add(1)
	b.sleep(0)
	return b.Bucket.Attributes(ctx, name)
}

func (b *CountingLatencyBucket) Iter(ctx context.Context, dir string, f func(name string) error, options ...objstore.IterOption) error {
	b.nList.Add(1)
	b.sleep(0)
	return b.Bucket.Iter(ctx, dir, f, options...)
}

func (b *CountingLatencyBucket) IterWithAttributes(ctx context.Context, dir string, f func(attrs objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	b.nList.Add(1)
	b.sleep(0)
	return b.Bucket.IterWithAttributes(ctx, dir, f, options...)
}
