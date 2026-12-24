package promcompliance

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/prometheus/compliance"
	"github.com/prometheus/compliance/promql/comparer"
	"github.com/prometheus/prometheus/prompb"

	"prom-compliance/prombench"
)

// metricPrefix is the metric family every failing shape selects.
const metricPrefix = "demo_"

// recordedMetric is the one metric every failing shape reads.
const recordedMetric = "demo_memory_usage_bytes"

// failingShapes are the nine expression shapes that returned a completely empty matrix on the first
// `.tmb` v4 compliance run (`plans/13-vm-codec-prefix-and-chunk-cap.md`, "Honest caveat"), spelled
// out for the suite's `end`: the `log10(-m)` variant, the `quantile_over_time(-0.5, m[.])` variants
// (whose windows reach back into the coarse 2-minute part of the replay), and the many-series binary
// expressions that pair every `demo_memory_usage_bytes` series with itself. These are reconstructed
// from `promql-test-queries.yml` plus the suite's variant expansion, not read out of a retained
// failure log: the original run's log was not kept.
func failingShapes() []string {
	return []string{
		"log10(-demo_memory_usage_bytes)",
		"quantile_over_time(-0.5, demo_memory_usage_bytes[15s])",
		"quantile_over_time(-0.5, demo_memory_usage_bytes[1m])",
		"quantile_over_time(-0.5, demo_memory_usage_bytes[5m])",
		"quantile_over_time(-0.5, demo_memory_usage_bytes[15m])",
		"quantile_over_time(-0.5, demo_memory_usage_bytes[1h])",
		"demo_memory_usage_bytes / on(instance, job, type, __name__) demo_memory_usage_bytes",
		"sum by(instance, type) (demo_memory_usage_bytes) >= on(instance, type) group_left(job) demo_memory_usage_bytes",
		"demo_memory_usage_bytes / on(instance, type, job, non_existent) demo_memory_usage_bytes",
		// Observed failing in a later suite run, and only in their last evaluation step: functions that
		// extrapolate to the end of their window notice a missing tail sample where a plain selector
		// does not.
		"increase(demo_cpu_usage_seconds_total[5m])",
		"log10(demo_memory_usage_bytes)",
		"sum by(instance, type) (demo_memory_usage_bytes) > on(instance, type) group_left(job) demo_memory_usage_bytes",
	}
}

// rangeSelector picks the `[..]` window out of a query, for the raw Remote Read's lower bound.
var rangeSelector = regexp.MustCompile(`\[([0-9]+(?:ms|s|m|h))\]`)

// TestReplayFrozenInput replays one recorded scrape replay (recorded with `TMB_FIXTURE_OUT`), proves
// the stored samples are bit-identical to the recorded ones, and then runs the nine failing shapes
// serially and at the original concurrent load, with compaction off and with overlapping
// flush/compaction.
//
// Opt-in: a frozen-fixture replay is a diagnosis, not part of the release gate, so
// `scripts/prom-compliance.sh` keeps running the untouched upstream suite.
func TestReplayFrozenInput(t *testing.T) {
	dir := os.Getenv("TMB_REPLAY_FIXTURE")
	if dir == "" {
		t.Skip("set TMB_REPLAY_FIXTURE to a recorded fixture directory")
	}
	fixture, err := prombench.LoadFixture(dir)
	if err != nil {
		t.Fatalf("load fixture %s: %v", dir, err)
	}
	binary, err := prombench.PrometheusBinary()
	if err != nil {
		t.Fatalf("stock Prometheus binary: %v", err)
	}
	end := time.UnixMilli(fixture.EndMs).UTC()
	start := end.Add(-10 * time.Minute)
	t.Logf("fixture %s: %d payloads, %d scrapes, %d %s samples, end=%s",
		dir, len(fixture.Payloads), len(fixture.Pushed), fixture.SampleCount(metricPrefix), metricPrefix, end)

	repeats := envInt("TMB_REPLAY_REPEATS", 2)
	concurrency := envInt("TMB_REPLAY_CONCURRENCY", 120)
	for _, compaction := range []bool{false, true} {
		for rep := 0; rep < repeats; rep++ {
			name := fmt.Sprintf("compaction=%t/rep=%02d", compaction, rep)
			t.Run(name, func(t *testing.T) {
				replayOnce(t, binary, tmbServerBinary(t), fixture, start, end, compaction, concurrency)
			})
		}
	}
}

// replayOnce is one matrix cell: fresh prefix, frozen input, digest, serial and concurrent queries.
func replayOnce(
	t *testing.T,
	promBinary, tmbBinary string,
	fixture prombench.Fixture,
	start, end time.Time,
	compaction bool,
	concurrency int,
) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg, err := prombench.DefaultTmbConfig(tmbBinary, fmt.Sprintf("tmb-replay-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	if !compaction {
		// Brute force: no flush or compaction timer may touch the store while the queries run.
		cfg.FlushIntervalS = 3600
		cfg.CompactIntervalS = 3600
	} else {
		// Every query reads `MANIFEST.json` from S3 instead of the 1 s cache, so each of the thousands
		// of reads below races the flush and compaction CAS writes of the same object.
		cfg.CatalogCacheMS = 0
	}
	server, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Proc.Stop()
	if _, err := server.WaitReady(ctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if objects, bytes, err := cfg.S3Usage(); err == nil {
			t.Logf("s3 footprint: %d objects, %d bytes", objects, bytes)
		}
		prombench.Purge(cfg)
	}()

	// The reference target's own head rejects samples older than one chunk range, so feed our side
	// the same window: otherwise the comparison would compare more samples against fewer.
	pushed, dropped := prombench.HeadWindowFilter(fixture.Pushed, time.Now())
	if dropped > 0 {
		t.Logf("%d samples older than the reference's %s head window dropped from both sides",
			dropped, prombench.HeadChunkRange)
	}
	want := prombench.SampleDigest(prombench.MergeSeries(pushed, metricPrefix))
	wantSamples := prombench.CountSamples(pushed, metricPrefix)
	if wantSamples == 0 {
		t.Fatal("fixture has no samples left inside the head window: re-record it")
	}

	// Explicit end of input: every scrape acknowledged, then one flush, then an empty hot memtable.
	written := int64(0)
	for _, scrape := range pushed {
		for _, ts := range scrape {
			written += int64(len(ts.Samples))
		}
	}
	for i, scrape := range pushed {
		if _, err := server.WriteRemote(ctx, scrape); err != nil {
			t.Fatalf("push scrape %d/%d: %v", i+1, len(pushed), err)
		}
	}
	if err := server.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	stats, err := server.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stats.HotSamples != 0 {
		t.Fatalf("hot memtable still holds %d samples after the flush", stats.HotSamples)
	}
	if stats.L0Blocks+stats.L1Blocks+stats.L2Blocks < 1 {
		t.Fatalf("no `.tmb` block on S3 after the flush: %+v", stats)
	}
	if stats.SamplesWritten != written {
		t.Fatalf("acknowledged %d samples but the server counted %d", written, stats.SamplesWritten)
	}
	t.Logf("ingested: %d samples written, %d flushes, %d compactions, %d L0 / %d L1 / %d L2 blocks",
		stats.SamplesWritten, stats.Flushes, stats.Compactions, stats.L0Blocks, stats.L1Blocks, stats.L2Blocks)

	// Raw layer first: what is on S3 must be bit-identical to the fixture, before any PromQL runs.
	readAll := func() ([]prompb.TimeSeries, int) {
		series, status, err := server.Read(ctx, demoMatchers(), 0, end.Add(time.Hour).UnixMilli())
		if err != nil {
			t.Fatalf("remote read all %s: status %d: %v", metricPrefix, status, err)
		}
		return series, status
	}
	if got, _ := readAll(); prombench.SampleDigest(got) != want {
		t.Fatalf("stored samples differ from the frozen input: got %s, want %s (%d series read back, %d samples wanted)",
			prombench.SampleDigest(got), want, len(got), wantSamples)
	}

	// The reference Prometheus scrapes the recorded payloads; the query Prometheus holds no samples
	// of its own and answers everything through Remote Read.
	replayer := compliance.NewScrapeServer(compliance.ScrapeServerOpts{Payloads: fixture.Payloads})
	defer replayer.Close()
	refPort, err := prombench.FreePort()
	if err != nil {
		t.Fatal(err)
	}
	work, err := os.MkdirTemp("", "tmb-replay-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(work)
	ref, err := prombench.StartPrometheus(ctx, work, promBinary, "reference",
		prombench.ReferenceScrapeConfig(15*time.Millisecond, "demo", replayer.HostPort(t)), refPort)
	if err != nil {
		t.Fatal(err)
	}
	defer ref.Stop()
	refAPI, err := promAPI("http://" + refPort)
	if err != nil {
		t.Fatal(err)
	}
	queryAPI, queryProc, err := startQueryPrometheus(ctx, work, promBinary, server.URL()+"/api/v1/read")
	if err != nil {
		t.Fatal(err)
	}
	defer queryProc.Stop()

	waitForReadiness(t, ctx, replayer, refAPI, end)
	waitForReadiness(t, ctx, nil, queryAPI, end)

	// Overlapping writes and reads, shaped like the run under test: the live scraper keeps appending
	// an `up` sample every scrape, the 2 s flusher publishes an L0 block per shard from it, and the
	// 3 s compactor merges the oldest blocks and deletes them again. That is what makes a query see
	// new blocks appear and old ones disappear while it scans.
	churnCtx, stopChurn := context.WithCancel(ctx)
	var churn sync.WaitGroup
	if compaction {
		churn.Add(2)
		go func() {
			defer churn.Done()
			beat := int64(0)
			for {
				select {
				case <-churnCtx.Done():
					return
				case <-time.After(100 * time.Millisecond):
					beat++
					_, err := server.WriteRemote(context.WithoutCancel(ctx), []prompb.TimeSeries{{
						Labels:  []prompb.Label{{Name: model.MetricNameLabel, Value: "tmb_replay_heartbeat"}},
						Samples: []prompb.Sample{{Value: 1, Timestamp: end.Add(time.Duration(beat) * time.Second).UnixMilli()}},
					}})
					if err != nil {
						return
					}
				}
			}
		}()
		go func() {
			defer churn.Done()
			for {
				select {
				case <-churnCtx.Done():
					return
				case <-time.After(200 * time.Millisecond):
					_ = server.Flush(context.WithoutCancel(ctx))
					_ = server.Compact(context.WithoutCancel(ctx))
				}
			}
		}()
	}

	comp := comparer.New(refAPI, queryAPI, nil)
	for _, query := range failingShapes() {
		compareShape(t, ctx, comp, server, query, start, end)
	}
	var wg sync.WaitGroup
	failures := make(chan string, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if msg := compareConcurrent(comp, server, failingShapes()[i%len(failingShapes())], start, end); msg != "" {
				failures <- msg
			}
		}(i)
	}
	wg.Wait()
	close(failures)
	stopChurn()
	churn.Wait()
	for msg := range failures {
		t.Error(msg)
	}

	// Nothing the queries or the churn did may have changed what is stored.
	if got, _ := readAll(); prombench.SampleDigest(got) != want {
		t.Fatalf("stored samples changed during the run: got %s, want %s", prombench.SampleDigest(got), want)
	}
	final, err := server.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if compaction && final.Compactions <= stats.Compactions {
		t.Fatalf("compaction-on cell ran %d compactions, the same as before the queries", final.Compactions)
	}
	t.Logf("after %d queries: %d compactions, %d L0 / %d L1 / %d L2 blocks, digest unchanged",
		len(failingShapes())*(1+concurrency), final.Compactions, final.L0Blocks, final.L1Blocks, final.L2Blocks)
}

// compareShape checks one shape serially: the raw Remote Read for its window, then the PromQL result.
func compareShape(t *testing.T, ctx context.Context, comp *comparer.Comparer, server *prombench.Tmb, query string, start, end time.Time) {
	t.Helper()
	mint := start.Add(-selectorWindow(query)).UnixMilli()
	series, status, err := server.Read(ctx, metricMatchers(), mint, end.UnixMilli())
	if err != nil {
		t.Fatalf("%s: raw remote read: status %d: %v", query, status, err)
	}
	samples := 0
	for _, ts := range series {
		samples += len(ts.Samples)
	}
	if samples == 0 {
		t.Fatalf("%s: raw remote read returned %d series with no samples in [%d, %d]", query, len(series), mint, end.UnixMilli())
	}
	res, err := comp.Compare(&comparer.TestCase{Query: query, Start: start, End: end, Resolution: 10 * time.Second})
	if err != nil {
		t.Fatalf("%s: compare: %v", query, err)
	}
	if res.UnexpectedFailure != "" {
		t.Fatalf("%s: query failed: %s", query, res.UnexpectedFailure)
	}
	if res.Diff != "" {
		t.Fatalf("%s: raw %d series / %d samples, PromQL diff (-ref +test):\n%s", query, len(series), samples, res.Diff)
	}
	t.Logf("%s: raw %d series / %d samples, PromQL identical", query, len(series), samples)
}

// compareConcurrent is `compareShape` for one goroutine of the concurrent pass: a message instead
// of `t.Fatalf`, because `testing` is not safe for `Fatalf` off the test goroutine.
func compareConcurrent(comp *comparer.Comparer, server *prombench.Tmb, query string, start, end time.Time) string {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mint := start.Add(-selectorWindow(query)).UnixMilli()
	series, status, err := server.Read(ctx, metricMatchers(), mint, end.UnixMilli())
	if err != nil {
		return fmt.Sprintf("%s: raw remote read: status %d: %v", query, status, err)
	}
	samples := 0
	for _, ts := range series {
		samples += len(ts.Samples)
	}
	if samples == 0 {
		return fmt.Sprintf("%s: raw remote read returned no samples in [%d, %d]", query, mint, end.UnixMilli())
	}
	res, err := comp.Compare(&comparer.TestCase{Query: query, Start: start, End: end, Resolution: 10 * time.Second})
	if err != nil {
		return fmt.Sprintf("%s: compare: %v", query, err)
	}
	if res.UnexpectedFailure != "" {
		return fmt.Sprintf("%s: query failed: %s", query, res.UnexpectedFailure)
	}
	if res.Diff != "" {
		return fmt.Sprintf("%s: PromQL diff (-ref +test):\n%s", query, res.Diff)
	}
	return ""
}

// selectorWindow is how far back a shape's selector reaches: its range, else the 5-minute lookback.
func selectorWindow(query string) time.Duration {
	if m := rangeSelector.FindStringSubmatch(query); m != nil {
		if d, err := time.ParseDuration(m[1]); err == nil {
			return d
		}
	}
	return 5 * time.Minute
}

// demoMatchers selects every metric family of the replay: the digest's unit.
func demoMatchers() []*prompb.LabelMatcher {
	return []*prompb.LabelMatcher{
		{Type: prompb.LabelMatcher_RE, Name: model.MetricNameLabel, Value: metricPrefix + ".*"},
	}
}

func metricMatchers() []*prompb.LabelMatcher {
	return []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_EQ, Name: model.MetricNameLabel, Value: recordedMetric}}
}

func promAPI(url string) (v1.API, error) {
	client, err := api.NewClient(api.Config{Address: url})
	if err != nil {
		return nil, err
	}
	return v1.NewAPI(client), nil
}

// startQueryPrometheus runs the scrape-less Prometheus that answers through Remote Read.
func startQueryPrometheus(ctx context.Context, dir, binary, readURL string) (v1.API, *prombench.Process, error) {
	port, err := prombench.FreePort()
	if err != nil {
		return nil, nil, err
	}
	proc, err := prombench.StartPrometheus(ctx, dir, binary, "query", prombench.QueryConfig(readURL), port)
	if err != nil {
		return nil, nil, err
	}
	api, err := promAPI("http://" + port)
	return api, proc, err
}

// waitForReadiness is the suite's own readiness probe: three instances of `demo_num_cpus` at `end`,
// after the reference target has scraped every recorded payload.
func waitForReadiness(t *testing.T, ctx context.Context, replayer *compliance.ScrapeServer, api v1.API, end time.Time) {
	t.Helper()
	if replayer != nil {
		select {
		case <-ctx.Done():
			t.Fatal("context done while the reference was scraping")
		case <-time.After(2 * time.Minute):
			t.Fatalf("reference scraped %d of %d payloads", replayer.ScrapedCount(), replayer.PayloadCount())
		case <-replayer.Done():
		}
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		value, _, _, err := api.Query(ctx, "count(demo_num_cpus)", end)
		if err == nil {
			if vector, ok := value.(model.Vector); ok && len(vector) == 1 && vector[0].Value == 3 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("target never became ready: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func envInt(name string, fallback int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	value := 0
	if _, err := fmt.Sscanf(raw, "%d", &value); err != nil || value <= 0 {
		return fallback
	}
	return value
}
