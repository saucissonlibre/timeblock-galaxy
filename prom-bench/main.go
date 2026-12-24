package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/go-kit/log"
	prom_storage "github.com/prometheus/prometheus/storage"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/s3"
)

// expectedSeries returns the known series count for scale-sensitive sanity checks
// (scaled-down fixtures may lack some label values).
func expectedSeries(name string, cfg FixtureConfig) (uint64, bool) {
	switch name {
	case "SingleMetricOneSeries":
		if 2 < cfg.Instances && 1 < cfg.Regions && 3 < cfg.Zones && 10 < cfg.Services && 1 < cfg.Environments {
			return 1, true
		}
		return 0, true
	case "NonExistentSeries":
		return 0, true
	}
	return 0, false
}

func suiteFixture(suite string) (FixtureConfig, error) {
	switch suite {
	case "a":
		return FixtureConfig{Metrics: 5, Instances: 100, Regions: 5, Zones: 10, Services: 20, Environments: 3, SamplesPerSeries: 1, StepMs: 15_000}, nil
	case "b":
		return FixtureConfig{Metrics: 5, Instances: 20, Regions: 5, Zones: 5, Services: 20, Environments: 3, SamplesPerSeries: 60, StepMs: 15_000}, nil
	default:
		return FixtureConfig{}, fmt.Errorf("unknown suite %q, expected a|b", suite)
	}
}

func main() {
	suite := flag.String("suite", "a", "benchmark suite: a (upstream 1.5M×1) or b (150k×60)")
	instances := flag.Int("instances", 0, "instances (0 = suite default)")
	zones := flag.Int("zones", 0, "zones (0 = suite default)")
	samples := flag.Int("samples-per-series", 0, "samples per series (0 = suite default)")
	stepMs := flag.Int64("step-ms", 15_000, "sample step in ms")
	runs := flag.Int("runs", 9, "timed runs per case/profile/mode (a verification pass runs first)")
	profilesFlag := flag.String("profiles", "local,zonal,regional", "comma-separated S3 latency profiles")
	endpoint := flag.String("endpoint", "127.0.0.1:7070", "S3 endpoint")
	bucketName := flag.String("bucket", "tmb-bench", "S3 bucket")
	tsdbDir := flag.String("tsdb-dir", "", "directory for the local TSDB block (default: temp dir)")
	out := flag.String("out", "target/prom-bench.json", "output JSON path (relative to CWD)")
	shardName := flag.String("shard-name", "", "parquet shard object name prefix (default: shard-<suite>)")
	flag.Parse()

	cfg, err := suiteFixture(*suite)
	if err != nil {
		fatal(err)
	}
	if *instances > 0 {
		cfg.Instances = *instances
	}
	if *zones > 0 {
		cfg.Zones = *zones
	}
	if *samples > 0 {
		cfg.SamplesPerSeries = *samples
	}
	cfg.StepMs = *stepMs
	profs, err := Profiles(strings.Split(*profilesFlag, ","))
	if err != nil {
		fatal(err)
	}
	if *runs < 1 {
		fatal("need --runs >= 1")
	}
	name := *shardName
	if name == "" {
		name = "shard-" + *suite
	}

	ctx := context.Background()
	cases := BenchmarkCases()
	rep := &Report{Suite: *suite, SamplesPerSeries: cfg.SamplesPerSeries, StepMs: cfg.StepMs, Runs: *runs, Series: cfg.SeriesCount()}

	// 1. Native Prometheus TSDB block on local disk: correctness ground truth + reference latency.
	dir := *tsdbDir
	if dir == "" {
		dir, err = os.MkdirTemp("", "tmb-prom-bench-tsdb")
		if err != nil {
			fatal(err)
		}
	}
	fmt.Fprintf(os.Stderr, "building TSDB block with %d series × %d samples in %s...\n", cfg.SeriesCount(), cfg.SamplesPerSeries, dir)
	db, block, blockBytes, err := buildTSDB(ctx, dir, cfg)
	if err != nil {
		fatal(err)
	}
	defer db.Close()
	rep.Tsdb.BlockBytes = blockBytes
	mint, maxt := block.MinTime(), block.MaxTime()

	// Empty SelectHints prune block chunks to [0, 0]; give the real range instead.
	tsdbHints := &prom_storage.SelectHints{Start: mint, End: maxt}
	tsdbQ, err := db.Querier(mint, math.MaxInt64)
	if err != nil {
		fatal(err)
	}
	defer tsdbQ.Close()

	// Verification pass first: TSDB reference digests, then timed runs.
	ref := make(map[string]DigestJSON, len(cases))
	for _, c := range cases {
		d, err := digestSeriesSet(tsdbQ.Select(ctx, true, tsdbHints, c.Matchers...))
		if err != nil {
			fatal(fmt.Errorf("tsdb %s: %w", c.Name, err))
		}
		if exp, ok := expectedSeries(c.Name, cfg); ok && d.SeriesCount != exp {
			fatal(fmt.Errorf("tsdb %s: expected %d series, got %d", c.Name, exp, d.SeriesCount))
		}
		ref[c.Name] = digestJSON(c.Name, d)
		rep.Tsdb.Queries = append(rep.Tsdb.Queries, ref[c.Name])
	}
	for _, c := range cases {
		lats, err := timedRuns(func() error {
			return consumeSeriesSet(tsdbQ.Select(ctx, true, tsdbHints, c.Matchers...))
		}, *runs)
		if err != nil {
			fatal(err)
		}
		rep.Tsdb.Timings = append(rep.Tsdb.Timings, Timing{ID: c.Name}.withProfile("local-disk", lats, LatencySnapshot{}))
	}
	fmt.Fprintf(os.Stderr, "TSDB block: %d bytes, %d cases verified\n", blockBytes, len(cases))

	// 2. parquet-common over live local S3 with production convert settings.
	raw := newS3Bucket(*endpoint, *bucketName)
	fmt.Fprintf(os.Stderr, "converting TSDB block to parquet-common (row groups of 100k, 8h columns, ZSTD)...\n")
	t0 := time.Now()
	if err := convertToParquet(ctx, raw, block, mint, maxt, name); err != nil {
		fatal(err)
	}
	lb, cb, err := parquetFileSizes(ctx, raw, name)
	if err != nil {
		fatal(err)
	}
	rep.Parquet.LabelsBytes, rep.Parquet.ChunksBytes = lb, cb
	fmt.Fprintf(os.Stderr, "converted in %s: labels=%d bytes, chunks=%d bytes\n", time.Since(t0).Round(time.Millisecond), lb, cb)

	// 3. Cold + warm runs per profile, each verifying digests before timing.
	for _, p := range profs {
		cbkt := NewCountingLatencyBucket(raw, p)
		if err := runParquetProfile(ctx, cbkt, name, cases, ref, *runs, p.Name, rep); err != nil {
			fatal(err)
		}
	}

	if err := writeJSON(*out, rep); err != nil {
		fatal(err)
	}
	fmt.Fprintf(os.Stderr, "wrote %s (TSDB + parquet-common verified on all %d cases)\n", *out, len(cases))
}

// runParquetProfile runs all cases cold (fresh shard open) and warm (reused shard) under
// one latency profile, verifying every digest against the TSDB reference before timing.
func runParquetProfile(ctx context.Context, cbkt *CountingLatencyBucket, name string, cases []Case, ref map[string]DigestJSON, runs int, profile string, rep *Report) error {
	mint, maxt := int64(0), int64(math.MaxInt64)

	// Cold: fresh NewParquetShardOpener + Queryable + Querier + Select + consume, per run.
	runCold := func(c Case, verify bool) (Digest, float64, LatencySnapshot, error) {
		cbkt.ResetCounters()
		t0 := time.Now()
		shard, err := openShard(ctx, cbkt, name)
		if err != nil {
			return Digest{}, 0, LatencySnapshot{}, err
		}
		defer shard.Close()
		qble, err := newQueryable(shard)
		if err != nil {
			return Digest{}, 0, LatencySnapshot{}, err
		}
		q, err := qble.Querier(mint, maxt)
		if err != nil {
			return Digest{}, 0, LatencySnapshot{}, err
		}
		defer q.Close()
		var d Digest
		if verify {
			d, err = parquetDigest(ctx, q, mint, maxt, c)
		} else {
			err = parquetConsume(ctx, q, mint, maxt, c)
		}
		return d, ms(time.Since(t0)), cbkt.Snapshot(), err
	}

	warmShard, err := openShard(ctx, cbkt, name)
	if err != nil {
		return err
	}
	defer warmShard.Close()
	warmQble, err := newQueryable(warmShard)
	if err != nil {
		return err
	}
	warmQ, err := warmQble.Querier(mint, maxt)
	if err != nil {
		return err
	}
	defer warmQ.Close()

	runWarm := func(c Case, verify bool) (Digest, float64, LatencySnapshot, error) {
		cbkt.ResetCounters()
		t0 := time.Now()
		var d Digest
		var err error
		if verify {
			d, err = parquetDigest(ctx, warmQ, mint, maxt, c)
		} else {
			err = parquetConsume(ctx, warmQ, mint, maxt, c)
		}
		return d, ms(time.Since(t0)), cbkt.Snapshot(), err
	}

	for _, c := range cases {
		// Verification pass first (before any timing), fail loudly on mismatch.
		d, _, _, err := runCold(c, true)
		if err != nil {
			return fmt.Errorf("parquet cold %s: %w", c.Name, err)
		}
		if want, ok := ref[c.Name]; !ok || !want.equal(d) {
			return fmt.Errorf("parquet cold %s digest mismatch vs TSDB:\n  got  %+v\n  want %+v", c.Name, d, want)
		}
		var lats []float64
		var snap LatencySnapshot
		for i := 0; i < runs; i++ {
			var lat float64
			if _, lat, snap, err = runCold(c, false); err != nil {
				return fmt.Errorf("parquet cold %s: %w", c.Name, err)
			}
			lats = append(lats, lat)
		}
		rep.Parquet.Timings = append(rep.Parquet.Timings, Timing{ID: c.Name, Mode: "cold"}.withProfile(profile, lats, snap))

		// The warm path gets its own verification pass before warm timing.
		if d, _, _, err = runWarm(c, true); err != nil {
			return fmt.Errorf("parquet warm %s: %w", c.Name, err)
		}
		if want, ok := ref[c.Name]; !ok || !want.equal(d) {
			return fmt.Errorf("parquet warm %s digest mismatch vs TSDB:\n  got  %+v\n  want %+v", c.Name, d, want)
		}
		lats = nil
		for i := 0; i < runs; i++ {
			var lat float64
			if _, lat, snap, err = runWarm(c, false); err != nil {
				return fmt.Errorf("parquet warm %s: %w", c.Name, err)
			}
			lats = append(lats, lat)
		}
		rep.Parquet.Timings = append(rep.Parquet.Timings, Timing{ID: c.Name, Mode: "warm"}.withProfile(profile, lats, snap))
	}
	return nil
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }

func timedRuns(fn func() error, runs int) ([]float64, error) {
	lats := make([]float64, 0, runs)
	for i := 0; i < runs; i++ {
		t0 := time.Now()
		if err := fn(); err != nil {
			return nil, err
		}
		lats = append(lats, ms(time.Since(t0)))
	}
	sort.Float64s(lats)
	return lats, nil
}

// newS3Bucket builds the production thanos-io/objstore S3 bucket against the live endpoint.
func newS3Bucket(endpoint, bucket string) objstore.Bucket {
	cfg := s3.Config{
		Endpoint:  endpoint,
		Bucket:    bucket,
		AccessKey: "tmbadmin",
		SecretKey: "tmbsecret123",
		Region:    "us-east-1",
		Insecure:  true,
	}
	bkt, err := s3.NewBucketWithConfig(log.NewNopLogger(), cfg, "prom-bench", nil)
	if err != nil {
		fatal(fmt.Errorf("s3.NewBucketWithConfig: %w", err))
	}
	return bkt
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func fatal(v any) {
	fmt.Fprintln(os.Stderr, "FATAL:", v)
	os.Exit(1)
}
