package prombench

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// TmbConfig is one `tmb-server` process on the local S3 bucket.
type TmbConfig struct {
	Bin       string
	Listen    string
	Endpoint  string
	Bucket    string
	AccessKey string
	SecretKey string
	// Prefix is the S3 key prefix of the WAL, the catalog and the blocks; a fresh one per run
	// keeps every run independent, and the same one across a restart is what crash recovery reads.
	Prefix string
	// WalIntervalMS is the group-commit window: how long a write may wait to share a fragment.
	WalIntervalMS int
	// WalShards is how many independent WALs (one manifest CAS each) the server partitions series
	// into: 8 lets commits, CAS and flushes use 8 cores.
	WalShards        int
	FlushIntervalS   int
	FlushMaxSamples  int
	CompactFanin     int
	CompactIntervalS int
	// SyncWal acks a write only once its WAL fragment is on S3.
	SyncWal bool
	// S3Profile is the simulated bucket under the server: local, zonal or regional.
	S3Profile string
	// CatalogCacheMS is how long a catalog listing may be served from memory (0 = never).
	CatalogCacheMS int
	// Log receives the server's stderr; nil discards it.
	Log io.Writer
}

// DefaultTmbConfig follows the local `scripts/local-s3.sh` credentials and the fast intervals
// both harnesses need to see `.tmb` blocks (not just hot RAM) within seconds.
func DefaultTmbConfig(bin, prefix string) (TmbConfig, error) {
	listen, err := FreePort()
	if err != nil {
		return TmbConfig{}, err
	}
	return TmbConfig{
		Bin:              bin,
		Listen:           listen,
		Endpoint:         envOr("TMB_S3_ENDPOINT", "http://127.0.0.1:7070"),
		Bucket:           envOr("TMB_S3_BUCKET", "tmb-bench"),
		AccessKey:        envOr("AWS_ACCESS_KEY_ID", "tmbadmin"),
		SecretKey:        envOr("AWS_SECRET_ACCESS_KEY", "tmbsecret123"),
		Prefix:           prefix,
		WalIntervalMS:    100,
		WalShards:        8,
		FlushIntervalS:   2,
		FlushMaxSamples:  250_000,
		CompactFanin:     2,
		CompactIntervalS: 3,
		SyncWal:          true,
		S3Profile:        "local",
		CatalogCacheMS:   1000,
	}, nil
}

func (c TmbConfig) args() []string {
	return []string{
		"--listen", c.Listen,
		"--endpoint", c.Endpoint,
		"--bucket", c.Bucket,
		"--access-key", c.AccessKey,
		"--secret-key", c.SecretKey,
		"--prefix", c.Prefix,
		fmt.Sprintf("--wal-interval-ms=%d", c.WalIntervalMS),
		fmt.Sprintf("--wal-shards=%d", c.WalShards),
		fmt.Sprintf("--flush-interval-s=%d", c.FlushIntervalS),
		fmt.Sprintf("--flush-max-samples=%d", c.FlushMaxSamples),
		fmt.Sprintf("--compact-fanin=%d", c.CompactFanin),
		fmt.Sprintf("--compact-interval-s=%d", c.CompactIntervalS),
		fmt.Sprintf("--sync-wal=%t", c.SyncWal),
		fmt.Sprintf("--s3-profile=%s", c.S3Profile),
		fmt.Sprintf("--catalog-cache-ms=%d", c.CatalogCacheMS),
	}
}

// Tmb is a running `tmb-server`.
type Tmb struct {
	Cfg    TmbConfig
	Proc   *Process
	client *http.Client
}

// StartTmbServer spawns the server; call WaitReady before using it.
func StartTmbServer(ctx context.Context, cfg TmbConfig) (*Tmb, error) {
	log := cfg.Log
	if log == nil && os.Getenv("DEBUG") != "" {
		log = os.Stderr
	}
	proc, err := StartProcess(ctx, ".", log, cfg.Bin, cfg.args()...)
	if err != nil {
		return nil, fmt.Errorf("start tmb-server: %w", err)
	}
	return &Tmb{Cfg: cfg, Proc: proc, client: &http.Client{Timeout: 2 * time.Minute}}, nil
}

// Dial talks to an already-running tmb-server at baseURL.
func Dial(baseURL string) *Tmb {
	return &Tmb{Cfg: TmbConfig{Listen: strings.TrimPrefix(baseURL, "http://")}, client: &http.Client{Timeout: 2 * time.Minute}}
}

// URL is the HTTP base URL of the server.
func (o *Tmb) URL() string { return "http://" + o.Cfg.Listen }

// WaitReady polls `/-/ready` until the server answers: `tmb-server` only binds that port after
// it has replayed the WAL, so this is also the crash-recovery time.
func (o *Tmb) WaitReady(ctx context.Context, timeout time.Duration) (time.Duration, error) {
	start := time.Now()
	deadline := start.Add(timeout)
	for {
		if err := o.ready(ctx); err == nil {
			return time.Since(start), nil
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("tmb-server at %s not ready after %s", o.URL(), timeout)
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-o.Proc.exited:
			return 0, fmt.Errorf("tmb-server exited before becoming ready")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (o *Tmb) ready(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, o.URL()+"/-/ready", nil)
	if err != nil {
		return err
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

// Stats is the JSON of `GET /-/stats`.
type Stats struct {
	HotSamples      int64 `json:"hot_samples"`
	FlushingSamples int64 `json:"flushing_samples"`
	L0Blocks        int64 `json:"l0_blocks"`
	L1Blocks        int64 `json:"l1_blocks"`
	L2Blocks        int64 `json:"l2_blocks"`
	WriteRequests   int64 `json:"write_requests"`
	SamplesWritten  int64 `json:"samples_written"`
	ReadRequests    int64 `json:"read_requests"`
	Flushes         int64 `json:"flushes"`
	Compactions     int64 `json:"compactions"`
	SyncWal         bool  `json:"sync_wal"`
	WalShards       int64 `json:"wal_shards"`
	Wal             struct {
		NextSeq             int64 `json:"next_seq"`
		FragmentsWritten    int64 `json:"fragments_written"`
		CompactedThroughSeq int64 `json:"compacted_through_seq"`
		Fragments           int64 `json:"fragments"`
		Shards              []struct {
			Shard               int   `json:"shard"`
			NextSeq             int64 `json:"next_seq"`
			CompactedThroughSeq int64 `json:"compacted_through_seq"`
			Fragments           int64 `json:"fragments"`
		} `json:"shards"`
	} `json:"wal"`
	S3 struct {
		Profile string    `json:"profile"`
		Get     OpLatency `json:"get"`
		Put     OpLatency `json:"put"`
		Head    OpLatency `json:"head"`
	} `json:"s3"`
	Blocks []BlockStats `json:"blocks"`
}

// OpLatency is one store operation's call count and latency percentiles, in milliseconds.
type OpLatency struct {
	Calls int64   `json:"calls"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
}

// BlockStats is one live `.tmb` block in the catalog.
type BlockStats struct {
	ID         int64 `json:"id"`
	Level      int   `json:"level"`
	NumSeries  int64 `json:"num_series"`
	NumSamples int64 `json:"num_samples"`
	Metrics    int64 `json:"metrics"`
}

// Stats reads `GET /-/stats`.
func (o *Tmb) Stats(ctx context.Context) (Stats, error) {
	var stats Stats
	body, err := o.post(ctx, http.MethodGet, "/-/stats", nil)
	if err != nil {
		return stats, err
	}
	return stats, json.Unmarshal(body, &stats)
}

// Flush seals the hot memtable into an L0 `.tmb` block on S3.
func (o *Tmb) Flush(ctx context.Context) error {
	_, err := o.post(ctx, http.MethodPost, "/-/flush", nil)
	return err
}

// Compact merges the L0 blocks into one L1 block.
func (o *Tmb) Compact(ctx context.Context) error {
	_, err := o.post(ctx, http.MethodPost, "/-/compact", nil)
	return err
}

// QueryLog is the JSON of `GET /-/queries`: the per-query X-ray of the last reads the server ran.
type QueryLog struct {
	Count   int          `json:"count"`
	Summary QuerySummary `json:"summary"`
	Recent  []QueryTrace `json:"recent"`
}

// QuerySummary aggregates the traces in the ring.
type QuerySummary struct {
	TotalP50Ms   float64 `json:"total_p50_ms"`
	TotalP95Ms   float64 `json:"total_p95_ms"`
	CatalogP50Ms float64 `json:"catalog_p50_ms"`
	ScanP50Ms    float64 `json:"scan_p50_ms"`
	S3IoP50Ms    float64 `json:"s3_io_p50_ms"`
	MergeP50Ms   float64 `json:"merge_p50_ms"`
	EncodeP50Ms  float64 `json:"encode_p50_ms"`
	AvgS3Gets    float64 `json:"avg_s3_gets"`
	AvgS3Bytes   float64 `json:"avg_s3_bytes"`
}

// QueryTrace is one Remote Read query, phase by phase. S3IoMs is the sum of its GET latencies,
// which exceeds ScanMs whenever its block scans overlapped.
type QueryTrace struct {
	ID              uint64  `json:"id"`
	QueryMatchers   string  `json:"query_matchers"`
	MinTsMs         int64   `json:"min_ts_ms"`
	MaxTsMs         int64   `json:"max_ts_ms"`
	TimeRangeMs     int64   `json:"time_range_ms"`
	CatalogMs       float64 `json:"catalog_ms"`
	ScanMs          float64 `json:"scan_ms"`
	S3IoMs          float64 `json:"s3_io_ms"`
	MergeMs         float64 `json:"merge_ms"`
	EncodeMs        float64 `json:"encode_ms"`
	TotalMs         float64 `json:"total_ms"`
	BlocksScanned   int64   `json:"blocks_scanned"`
	S3Gets          int64   `json:"s3_gets"`
	S3Bytes         int64   `json:"s3_bytes"`
	SeriesReturned  int64   `json:"series_returned"`
	SamplesReturned int64   `json:"samples_returned"`
}

// MaxID is the newest trace id in the ring (0 when it is empty).
func (l QueryLog) MaxID() uint64 {
	var max uint64
	for _, t := range l.Recent {
		max = maxOf(max, t.ID)
	}
	return max
}

// Since returns the traces newer than id.
func (l QueryLog) Since(id uint64) []QueryTrace {
	var out []QueryTrace
	for _, t := range l.Recent {
		if t.ID > id {
			out = append(out, t)
		}
	}
	return out
}

// Queries reads `GET /-/queries`.
func (o *Tmb) Queries(ctx context.Context) (QueryLog, error) {
	var log QueryLog
	body, err := o.post(ctx, http.MethodGet, "/-/queries", nil)
	if err != nil {
		return log, err
	}
	return log, json.Unmarshal(body, &log)
}

// ResetQueries clears the query traces and the S3 latency samples: a clean benchmark phase.
func (o *Tmb) ResetQueries(ctx context.Context) error {
	_, err := o.post(ctx, http.MethodPost, "/-/queries/reset", nil)
	return err
}

func maxOf(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

// Raw reads one admin endpoint (`/-/stats`, `/-/queries`) as-is.
func (o *Tmb) Raw(ctx context.Context, path string) ([]byte, error) {
	return o.post(ctx, http.MethodGet, path, nil)
}

func (o *Tmb) post(ctx context.Context, method, path string, body io.Reader) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, o.URL()+path, body)
	if err != nil {
		return nil, err
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(out)))
	}
	return out, nil
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
