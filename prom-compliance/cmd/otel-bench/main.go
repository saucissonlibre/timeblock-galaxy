// Command otel-bench is the v1 OpenTelemetry benchmark for tmb-server:
//
//  1. OTLP ingest — real `ExportMetricsServiceRequest` protobufs over `POST /v1/metrics`
//     (K8s-shaped Gauges, Cumulative/Delta Sums, Explicit Histograms and Exponential Histograms
//     across Resource/Scope/DataPoint scopes), live L0→L1→L2 compaction while pushing, a Remote
//     Write 2.0 native-histogram round trip, a gzipped OTLP request, and a SIGKILL crash that must
//     recover every datapoint of all 4 metric types (the command exits non-zero on any loss);
//  2. S3 storage breakdown and a Local vs Regional S3 PromQL X-ray of 5 real queries, including
//     `histogram_quantile` on both Explicit and Exponential Histograms.
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"prom-compliance/prombench"
)

type xrayRow struct {
	name     string
	expr     string
	summary  string
	wallMs   float64
	serverMs float64
	gets     int64
	bytes    int64
	blocks   int64
	series   int64
	samples  int64
}

type benchQuery struct {
	name string
	expr string
}

var phase2Queries = []benchQuery{
	{"p95 exp histogram", "histogram_quantile(0.95, " + metricExpHist + ")"},
	{"p95 explicit histogram", "histogram_quantile(0.95, " + metricExplicitHist + ")"},
	{"histogram_count", "histogram_count(" + metricExplicitHist + ")"},
	{"selective pod rate", `rate(` + metricSumRequests + `{pod="pod-00042"}[5m])`},
	{"fleet avg by service", "avg by (service) (" + metricGaugeCPU + ")"},
}

func main() {
	bin := flag.String("tmb-server", "target/release/tmb-server", "tmb-server binary")
	prefix := flag.String("prefix", fmt.Sprintf("otel-%d", time.Now().Unix()), "S3 prefix of the run")
	series := flag.Int("series", 12000, "total OTel series (pods × 6 metrics)")
	writers := flag.Int("writers", 16, "concurrent OTLP writers")
	batchPods := flag.Int("batch-pods", 4, "pods per OTLP request")
	warmRepeats := flag.Int("warm-repeats", 5, "warm runs per query (median reported)")
	keepPrefix := flag.Bool("keep-prefix", false, "leave the S3 prefix behind after the run")
	flag.Parse()

	ctx := context.Background()
	endNS := (time.Now().Unix() - 30) * int64(time.Second)
	ds, err := buildDataset(*series, endNS)
	if err != nil {
		fatalf("dataset: %v", err)
	}
	fmt.Printf("# tmb-server — OTel v1 benchmark (OTLP `/v1/metrics`, Prometheus Native Histograms, RW 2.0)\n\n")
	fmt.Printf("## Dataset\n\n")
	fmt.Printf("| Metric | Value |\n|---|---|\n")
	fmt.Printf("| Series | %s (%d pods × %d metrics) |\n", thousands(int64(ds.series)), ds.pods, metricsPerPod)
	fmt.Printf("| Datapoints | %s (%d per pod across 4 OTel types) |\n", thousands(ds.datapoints), datapointsPod)
	fmt.Printf("| Types | %d Gauge, %d Sum (Cumulative + Delta), %d Explicit Histogram (12 bounds), %d Exponential Histogram (scale %d, %d buckets) |\n",
		ds.pods*2, ds.pods*2, ds.pods, ds.pods, expScale, expBucket)
	fmt.Printf("| Scopes | Resource (cluster, namespace, service, pod, node) · Scope (otel.scope.name/version + sdk attrs) · DataPoint (route, method, status_code + sparse) |\n")
	fmt.Printf("| Timestamps | 15 s interval, nanosecond precision, newest at %s |\n\n", time.Unix(endNS/1e9, 0).UTC().Format(time.RFC3339))

	cfg, err := prombench.DefaultTmbConfig(*bin, *prefix)
	if err != nil {
		fatalf("config: %v", err)
	}
	// Size-triggered flushes + the live compactor pacer give a deterministic L0→L1→L2 pipeline
	// during ingest without a timer flush racing the SIGKILL snapshot at the end.
	cfg.FlushIntervalS = 3600
	cfg.FlushMaxSamples = 25_000
	cfg.CompactFanin = 2
	cfg.CompactIntervalS = 3600
	cfg.WalIntervalMS = 100
	cfg.WalShards = 8
	cfg.SyncWal = true
	cfg.CatalogCacheMS = 1000
	cfg.S3Profile = "local"

	p1, err := runPhase1(ctx, cfg, ds, *writers, *batchPods)
	if err != nil {
		fatalf("phase 1: %v", err)
	}
	fmt.Printf("## Phase 1 — OTLP ingest, live L0→L1→L2 compaction, SIGKILL recovery\n\n")
	fmt.Print(p1.markdown(ds))

	timeSec := strconv.FormatInt(ds.endNS/1e9, 10)
	profiles := make([]profileXray, 0, 2)
	for _, profile := range []string{"local", "regional"} {
		fmt.Fprintf(os.Stderr, "== phase 2 (%s S3) ==\n", profile)
		out, err := runProfile(ctx, cfg, profile, timeSec, *warmRepeats)
		if err != nil {
			fatalf("phase 2 %s: %v", profile, err)
		}
		profiles = append(profiles, out)
	}
	fmt.Printf("## Phase 2 — S3 storage breakdown and Local vs Regional S3 PromQL X-ray\n\n")
	fmt.Printf("| Storage | Value |\n|---|---|\n")
	fmt.Printf("| S3 objects | %s |\n", thousands(int64(p1.objects)))
	fmt.Printf("| S3 footprint (WAL cursor, catalog, blocks) | %s |\n", mib(p1.bytes))
	fmt.Printf("| **Bytes / datapoint** | **%.2f B/datapoint** (%s datapoints) |\n", p1.bytesPerDP, thousands(p1.pushed))
	fmt.Printf("| Live blocks after final compaction | %s |\n\n", p1.finalBlocks)
	for _, p := range profiles {
		fmt.Printf("#### %s S3 — %s\n\n", capitalize(p.profile), p.desc)
		fmt.Printf("Restart against the same prefix: ready in %s, %s, S3 GET p50/p95 %s / %s over %s calls.\n\n",
			durStr(p.recovery), p.blocks, msF(p.s3Get.P50Ms), msF(p.s3Get.P95Ms), thousands(p.s3Get.Calls))
		fmt.Printf("Cold (fresh server, no open readers):\n\n%s\n", xrayTable(p.cold))
		fmt.Printf("Warm (median of %d runs per query):\n\n%s\n", *warmRepeats, xrayTable(p.warm))
	}

	if !*keepPrefix {
		prombench.Purge(cfg)
	}
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

func profileDescription(profile string) string {
	switch profile {
	case "regional":
		return "simulated AWS S3 Standard: 25 ms TTFB, 100 MiB/s per stream"
	default:
		return "raw loopback `versitygw`, nothing added"
	}
}

type phase1Result struct {
	ingestDur     time.Duration
	ingestPushed  int64
	requests      int64
	failed        int64
	cpuSeconds    float64
	cpuCores      float64
	peakRSS       int64
	liveCompacts  int64
	ingestStats   prombench.Stats
	beforeKill    prombench.Stats
	recovery      time.Duration
	afterRestart  prombench.Stats
	hotReplayed   int64
	pushed        int64
	recovered     int64
	rw2           rw2Result
	rw2P95        float64
	gzipPushed    int64
	canaryPushed  int64
	objects       int
	bytes         int64
	bytesPerDP    float64
	finalBlocks   string
	recoveryCheck string
}

func (p phase1Result) markdown(ds *dataset) string {
	var b strings.Builder
	fmt.Fprintf(&b, "| Metric | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| OTLP ingest datapoints | %s |\n", thousands(p.ingestPushed))
	fmt.Fprintf(&b, "| OTLP ingest time | %s |\n", durStr(p.ingestDur))
	fmt.Fprintf(&b, "| **OTLP ingest rate** | **%s datapoints/s** (%s requests, %d failed) |\n",
		thousands(int64(float64(p.ingestPushed)/p.ingestDur.Seconds())), thousands(p.requests), p.failed)
	fmt.Fprintf(&b, "| tmb-server CPU | **%.2f cores** (%.1f CPU-seconds / %s wall) |\n",
		p.cpuCores, p.cpuSeconds, durStr(p.ingestDur))
	fmt.Fprintf(&b, "| tmb-server peak RSS | %s |\n", mib(p.peakRSS))
	fmt.Fprintf(&b, "| Live flushes during ingest | %s |\n", thousands(p.ingestStats.Flushes))
	fmt.Fprintf(&b, "| Live L0→L1→L2 compactions during ingest | %s (%d live compaction calls) |\n",
		thousands(p.ingestStats.Compactions), p.liveCompacts)
	fmt.Fprintf(&b, "| Blocks at SIGKILL | %d L0 + %d L1 + %d L2 (flushes %s, compactions %s) |\n",
		p.beforeKill.L0Blocks, p.beforeKill.L1Blocks, p.beforeKill.L2Blocks,
		thousands(p.beforeKill.Flushes), thousands(p.beforeKill.Compactions))
	fmt.Fprintf(&b, "| WAL fragments written | %s |\n", thousands(p.beforeKill.Wal.FragmentsWritten))
	fmt.Fprintf(&b, "| **SIGKILL recovery** | ready in %s, replayed %s hot datapoints from WAL |\n",
		durStr(p.recovery), thousands(p.hotReplayed))
	fmt.Fprintf(&b, "| **Datapoint loss across SIGKILL** | **%s pushed / %s recovered → 0 lost** (%s) |\n",
		thousands(p.pushed), thousands(p.recovered), p.recoveryCheck)
	fmt.Fprintf(&b, "| RW 2.0 native histograms | %d histograms written, response header %d; `histogram_quantile(0.95)` = %.2f ms |\n",
		p.rw2.histograms, p.rw2.written, p.rw2P95)
	fmt.Fprintf(&b, "| Gzip OTLP probe | %s datapoints verified after restart |\n", thousands(p.gzipPushed))
	fmt.Fprintf(&b, "| Crash canary (all 4 types in WAL) | %s datapoints verified after restart |\n", thousands(p.canaryPushed))
	fmt.Fprintf(&b, "| Final live blocks | %s |\n\n", p.finalBlocks)
	return b.String()
}

func joinPods(payloads [][]byte, idxs []int) []byte {
	total := 0
	var tmp [10]byte
	for _, i := range idxs {
		n := binary.PutUvarint(tmp[:], uint64(len(payloads[i])))
		total += 1 + n + len(payloads[i])
	}
	out := make([]byte, 0, total)
	for _, i := range idxs {
		out = append(out, 0x0a)
		out = binary.AppendUvarint(out, uint64(len(payloads[i])))
		out = append(out, payloads[i]...)
	}
	return out
}

func pushDataset(ctx context.Context, client *http.Client, baseURL string, d *dataset, batchPods, writers int) (int64, int64, int64, error) {
	if batchPods < 1 {
		batchPods = 1
	}
	if writers < 1 {
		writers = 1
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan []int)
	var requests, failed, datapoints int64
	var mu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup
	for w := 0; w < min(writers, d.pods); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range jobs {
				if ctx.Err() != nil {
					return
				}
				body := joinPods(d.payloads, batch)
				if _, _, err := postOTLP(ctx, client, baseURL, body, false); err != nil {
					atomic.AddInt64(&failed, 1)
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("batch pods %v (len %d): %w", batch, len(body), err)
						cancel()
					}
					mu.Unlock()
					return
				}
				atomic.AddInt64(&requests, 1)
				atomic.AddInt64(&datapoints, int64(len(batch))*datapointsPod)
			}
		}()
	}
	go func() {
		defer close(jobs)
		for start := 0; start < len(d.payloads); start += batchPods {
			end := min(start+batchPods, len(d.payloads))
			idxs := make([]int, end-start)
			for i := start; i < end; i++ {
				idxs[i-start] = i
			}
			select {
			case jobs <- idxs:
			case <-ctx.Done():
				return
			}
		}
	}()
	wg.Wait()
	return requests, failed, datapoints, firstErr
}

func checkSeriesCount(ctx context.Context, client *http.Client, server *prombench.Tmb, expr, timeSec string, want int) (apiResult, error) {
	res, _, err := promQuery(ctx, client, server.URL(), expr, timeSec)
	if err != nil {
		return res, err
	}
	if res.Series() != want {
		return res, fmt.Errorf("%s: got %d series, want %d", expr, res.Series(), want)
	}
	for _, p := range res.points {
		if math.IsNaN(p.value) || math.IsInf(p.value, 0) {
			return res, fmt.Errorf("%s: non-finite value %v", expr, p.value)
		}
	}
	return res, nil
}

func checkPodValue(ctx context.Context, client *http.Client, server *prombench.Tmb, expr, timeSec, pod string, want, tol float64) error {
	res, _, err := promQuery(ctx, client, server.URL(), expr, timeSec)
	if err != nil {
		return err
	}
	got, ok := res.ValueFor(pod)
	if !ok {
		return fmt.Errorf("%s: no series with pod=%q (got %d series)", expr, pod, res.Series())
	}
	if math.Abs(got-want) > tol {
		return fmt.Errorf("%s: pod %s value %v, want %v", expr, pod, got, want)
	}
	return nil
}

func runPhase1(ctx context.Context, cfg prombench.TmbConfig, ds *dataset, writers, batchPods int) (phase1Result, error) {
	var out phase1Result
	server, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		return out, err
	}
	killed := false
	defer func() {
		if !killed {
			server.Proc.Stop()
		}
	}()
	if _, err := server.WaitReady(ctx, time.Minute); err != nil {
		return out, err
	}
	client := &http.Client{Timeout: 2 * time.Minute}
	pid := server.Proc.PID()
	before, err := readProc(pid)
	if err != nil {
		return out, err
	}

	// Live compactor pacer: keeps the server's L0→L1→L2 pipeline working while the dataset streams in.
	compCtx, stopComp := context.WithCancel(ctx)
	var liveCompacts int64
	var compWG sync.WaitGroup
	compWG.Add(1)
	go func() {
		defer compWG.Done()
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-compCtx.Done():
				return
			case <-t.C:
				if err := server.Compact(compCtx); err == nil {
					atomic.AddInt64(&liveCompacts, 1)
				}
			}
		}
	}()

	var peakRSS atomic.Int64
	stopPoll := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stopPoll:
				return
			case <-t.C:
				if s, err := readProc(pid); err == nil {
					for {
						cur := peakRSS.Load()
						if s.rssBytes <= cur || peakRSS.CompareAndSwap(cur, s.rssBytes) {
							break
						}
					}
				}
			}
		}
	}()

	start := time.Now()
	requests, failed, pushedMain, pushErr := pushDataset(ctx, client, server.URL(), ds, batchPods, writers)
	ingestDur := time.Since(start)
	stopComp()
	compWG.Wait()
	close(stopPoll)
	<-pollDone
	after, err := readProc(pid)
	if err != nil {
		// The server may have exited on failure; report the push error first if there was one.
		if pushErr != nil {
			return out, pushErr
		}
		return out, err
	}
	out.ingestDur = ingestDur
	out.requests = requests
	out.failed = failed
	out.cpuSeconds = after.cpuSeconds - before.cpuSeconds
	out.cpuCores = out.cpuSeconds / ingestDur.Seconds()
	out.peakRSS = max(peakRSS.Load(), after.rssBytes)
	out.liveCompacts = liveCompacts
	out.ingestPushed = pushedMain
	if pushErr != nil {
		return out, pushErr
	}
	if failed > 0 {
		return out, fmt.Errorf("%d OTLP requests failed", failed)
	}
	pushed := pushedMain

	// Make sure the pre-SIGKILL state really has an L2 block (timer compactions usually got there).
	stats, err := server.Stats(ctx)
	if err != nil {
		return out, err
	}
	out.ingestStats = stats
	for i := 0; i < 12; i++ {
		if stats.HotSamples > 0 || stats.FlushingSamples > 0 {
			if err := server.Flush(ctx); err != nil {
				return out, err
			}
		}
		if err := server.Compact(ctx); err != nil {
			return out, err
		}
		if stats, err = server.Stats(ctx); err != nil {
			return out, err
		}
		if stats.HotSamples == 0 && stats.FlushingSamples == 0 && stats.L0Blocks == 0 && stats.L1Blocks <= 1 {
			break
		}
	}

	// RW 2.0 native-histogram round trip.
	rw2Body, rw2Res, err := buildRW2NativeHistRequest(ds.endNS, 10)
	if err != nil {
		return out, err
	}
	rw2Res, err = postRW2(ctx, client, server.URL(), rw2Body, rw2Res)
	if err != nil {
		return out, err
	}
	if rw2Res.written != rw2Res.histograms {
		return out, fmt.Errorf("RW2 response reports %d histograms written, sent %d", rw2Res.written, rw2Res.histograms)
	}
	out.rw2 = rw2Res
	pushed += int64(rw2Res.histograms)

	// Optional gzip body on the same /v1/metrics endpoint.
	gzRaw, err := gzipBytes(exportRequest([][]byte{gzipProbePayload(ds.endNS)}))
	if err != nil {
		return out, err
	}
	if _, _, err := postOTLP(ctx, client, server.URL(), gzRaw, true); err != nil {
		return out, fmt.Errorf("gzip OTLP probe: %w", err)
	}
	out.gzipPushed = 3
	pushed += out.gzipPushed

	// Crash canary: one datapoint of each OTel metric type written only to the WAL, then SIGKILL.
	canaryTS := uint64(ds.endNS) + uint64(interval)
	if _, _, err := postOTLP(ctx, client, server.URL(), exportRequest([][]byte{canaryPayload(canaryTS)}), false); err != nil {
		return out, fmt.Errorf("crash canary OTLP: %w", err)
	}
	out.canaryPushed = 4
	pushed += out.canaryPushed

	if out.beforeKill, err = server.Stats(ctx); err != nil {
		return out, err
	}
	if err := server.Proc.Kill(); err != nil {
		return out, err
	}
	killed = true
	select {
	case <-server.Proc.Exited():
	case <-time.After(5 * time.Second):
		return out, fmt.Errorf("tmb-server did not exit after SIGKILL")
	}

	// Restart against the same prefix: WAL replay + blocks must hold every pushed datapoint.
	restarted, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		return out, err
	}
	defer restarted.Proc.Stop()
	recovery, err := restarted.WaitReady(ctx, 2*time.Minute)
	if err != nil {
		return out, err
	}
	out.recovery = recovery
	out.pushed = pushed
	afterRestart, err := restarted.Stats(ctx)
	if err != nil {
		return out, err
	}
	out.afterRestart = afterRestart
	out.hotReplayed = afterRestart.HotSamples
	var recovered int64 = afterRestart.HotSamples + afterRestart.FlushingSamples
	for _, b := range afterRestart.Blocks {
		recovered += b.NumSamples
	}
	out.recovered = recovered
	if recovered != pushed {
		return out, fmt.Errorf("SIGKILL loss: pushed %d datapoints but recovered %d (hot %d, blocks %d)",
			pushed, recovered, afterRestart.HotSamples, recovered-afterRestart.HotSamples-afterRestart.FlushingSamples)
	}
	out.recoveryCheck = "4 OTel types + RW2 native hist + gzip probe + crash canary verified"

	// Seal the replayed WAL tail and compact everything to L2 for Phase 2.
	if err := restarted.Flush(ctx); err != nil {
		return out, err
	}
	var finalStats prombench.Stats
	for i := 0; i < 8; i++ {
		if err := restarted.Compact(ctx); err != nil {
			return out, err
		}
		if finalStats, err = restarted.Stats(ctx); err != nil {
			return out, err
		}
		if finalStats.L0Blocks == 0 && finalStats.L1Blocks <= 1 && finalStats.L2Blocks > 0 {
			break
		}
	}
	if finalStats.L2Blocks == 0 {
		return out, fmt.Errorf("no L2 block after final compaction: %d L0 + %d L1 + %d L2",
			finalStats.L0Blocks, finalStats.L1Blocks, finalStats.L2Blocks)
	}
	out.finalBlocks = fmt.Sprintf("%d L0 + %d L1 + %d L2", finalStats.L0Blocks, finalStats.L1Blocks, finalStats.L2Blocks)

	// Per-type verification of the recovered dataset through /api/v1/query.
	endSec := strconv.FormatInt(ds.endNS/1e9, 10)
	canarySec := strconv.FormatInt(int64(canaryTS)/1e9, 10)
	checks := []struct {
		expr string
	}{
		{metricGaugeCPU},
		{metricGaugeMem},
		{metricSumQueue},
		{metricSumRequests},
	}
	for _, c := range checks {
		if _, err := checkSeriesCount(ctx, client, restarted, c.expr, endSec, ds.seriesPerMetric[c.expr]); err != nil {
			return out, err
		}
	}
	for _, c := range []struct {
		expr string
		want int
	}{
		{"histogram_quantile(0.95, " + metricExplicitHist + ")", ds.seriesPerMetric[metricExplicitHist]},
		{"histogram_quantile(0.95, " + metricExpHist + ")", ds.seriesPerMetric[metricExpHist]},
	} {
		res, err := checkSeriesCount(ctx, client, restarted, c.expr, endSec, c.want)
		if err != nil {
			return out, err
		}
		if !res.AllFinitePositive() {
			return out, fmt.Errorf("%s: non-positive/non-finite quantile", c.expr)
		}
	}
	if err := checkPodValue(ctx, client, restarted, metricGzipProbe, endSec, "pod-gzip", 9.0, 1e-9); err != nil {
		return out, err
	}
	rw2Query, _, err := promQuery(ctx, client, restarted.URL(), "histogram_quantile(0.95, "+metricRW2Hist+")", endSec)
	if err != nil {
		return out, err
	}
	rw2P95, ok := rw2Query.First()
	if !ok || math.Abs(rw2P95-7.6) > 1e-6 {
		return out, fmt.Errorf("RW2 native histogram p95 = %v (ok=%v), want 7.6", rw2P95, ok)
	}
	out.rw2P95 = rw2P95
	// Crash canary: each of the 4 OTel types replayed from the WAL.
	if err := checkPodValue(ctx, client, restarted, metricCanaryGauge, canarySec, "pod-crash", 77.5, 1e-9); err != nil {
		return out, err
	}
	if err := checkPodValue(ctx, client, restarted, metricCanarySum, canarySec, "pod-crash", 123, 1e-9); err != nil {
		return out, err
	}
	if err := checkPodValue(ctx, client, restarted, "histogram_count("+metricCanaryHist+")", canarySec, "pod-crash", 3, 1e-9); err != nil {
		return out, err
	}
	if err := checkPodValue(ctx, client, restarted, "histogram_quantile(0.95, "+metricCanaryExp+")", canarySec, "pod-crash", 3.8, 1e-6); err != nil {
		return out, err
	}

	// S3 footprint of the fully compacted dataset.
	objects, bytes, err := cfg.S3Usage()
	if err != nil {
		return out, err
	}
	out.objects = objects
	out.bytes = bytes
	out.bytesPerDP = float64(bytes) / float64(pushed)
	return out, nil
}

type profileXray struct {
	profile  string
	desc     string
	recovery time.Duration
	cold     []xrayRow
	warm     []xrayRow
	s3Get    prombench.OpLatency
	blocks   string
}

func validateResult(expr string, res apiResult) error {
	if res.Series() == 0 {
		return fmt.Errorf("%s: empty result", expr)
	}
	for _, p := range res.points {
		if math.IsNaN(p.value) || math.IsInf(p.value, 0) {
			return fmt.Errorf("%s: non-finite value %v", expr, p.value)
		}
	}
	return nil
}

func summarizeResult(res apiResult) string {
	if len(res.points) == 0 {
		return "empty"
	}
	minV, maxV := res.points[0].value, res.points[0].value
	for _, p := range res.points[1:] {
		minV = math.Min(minV, p.value)
		maxV = math.Max(maxV, p.value)
	}
	if math.Abs(maxV-minV) < 1e-12 {
		return fmt.Sprintf("%d series, value=%g", len(res.points), minV)
	}
	return fmt.Sprintf("%d series, min=%.3g max=%.3g", len(res.points), minV, maxV)
}

func runProfile(ctx context.Context, base prombench.TmbConfig, profile, timeSec string, warmRepeats int) (profileXray, error) {
	out := profileXray{profile: profile, desc: profileDescription(profile)}
	cfg := base
	cfg.S3Profile = profile
	client := &http.Client{Timeout: 2 * time.Minute}
	for _, q := range phase2Queries {
		server, err := prombench.StartTmbServer(ctx, cfg)
		if err != nil {
			return out, err
		}
		ready, err := server.WaitReady(ctx, 2*time.Minute)
		if err != nil {
			server.Proc.Stop()
			return out, err
		}
		if out.recovery == 0 {
			out.recovery = ready
		}
		coldRow, res, err := queryWithTrace(ctx, server, client, q.expr, timeSec)
		if err != nil {
			server.Proc.Stop()
			return out, err
		}
		if err := validateResult(q.expr, res); err != nil {
			server.Proc.Stop()
			return out, err
		}
		coldRow.name = q.name
		coldRow.summary = summarizeResult(res)
		out.cold = append(out.cold, coldRow)

		warms := make([]xrayRow, 0, warmRepeats)
		var lastSummary string
		for i := 0; i < warmRepeats; i++ {
			row, res, err := queryWithTrace(ctx, server, client, q.expr, timeSec)
			if err != nil {
				server.Proc.Stop()
				return out, err
			}
			if err := validateResult(q.expr, res); err != nil {
				server.Proc.Stop()
				return out, err
			}
			row.name = q.name
			lastSummary = summarizeResult(res)
			warms = append(warms, row)
		}
		warmRow := medianXray(warms)
		warmRow.name = q.name
		warmRow.summary = lastSummary
		out.warm = append(out.warm, warmRow)

		stats, err := server.Stats(ctx)
		if err != nil {
			server.Proc.Stop()
			return out, err
		}
		out.s3Get = stats.S3.Get
		out.blocks = fmt.Sprintf("%d L0 + %d L1 + %d L2", stats.L0Blocks, stats.L1Blocks, stats.L2Blocks)
		server.Proc.Stop()
	}
	return out, nil
}
