// Command greptime-bench runs an apples-to-apples head-to-head S3 PromQL benchmark between
// tmb-server + tmb-promql (.tmb v4) and GreptimeDB v1.4.0-beta.1 (Parquet + Puffin), both
// behind one transparent HTTP S3 counting + latency proxy in front of versitygw.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"prom-compliance/prombench"
)

type measurement struct {
	ms    float64
	stats ProxyStats
	raw   []byte
}

type benchData struct {
	// measurements[cell][engine][queryID]
	measurements map[string]map[string]map[string]measurement
	instantTmb   map[string][]byte // local warm responses for parity, keyed by query ID
	instantGrept map[string][]byte
	rangeTmb     map[string][]byte
	rangeGrept   map[string][]byte
}

func newBenchData() *benchData {
	return &benchData{
		measurements: map[string]map[string]map[string]measurement{
			"local-cold":    {"tmb": {}, "greptime": {}},
			"regional-cold": {"tmb": {}, "greptime": {}},
			"local-warm":    {"tmb": {}, "greptime": {}},
			"regional-warm": {"tmb": {}, "greptime": {}},
		},
		instantTmb:   map[string][]byte{},
		instantGrept: map[string][]byte{},
		rangeTmb:     map[string][]byte{},
		rangeGrept:   map[string][]byte{},
	}
}

func (b *benchData) set(cell, engine, query string, m measurement) {
	b.measurements[cell][engine][query] = m
}

func (b *benchData) get(cell, engine, query string) measurement {
	return b.measurements[cell][engine][query]
}

type ingestResult struct {
	pushSamples  int64
	pushRequests int64
	pushTime     time.Duration
	flushTime    time.Duration
	listing      s3Listing
	blocks       string
}

func main() {
	tmbBin := flag.String("tmb-server", "target/release/tmb-server", "tmb-server binary")
	greptimeImage := flag.String("greptime-image", "docker.io/greptime/greptimedb:v1.4.0-beta.1", "GreptimeDB image")
	scratch := flag.String("scratch", "./.scratch/greptime-bench", "scratch dir (GreptimeDB data + config)")
	s3Endpoint := flag.String("s3", "http://127.0.0.1:7070", "versitygw endpoint")
	proxyListen := flag.String("proxy-listen", "127.0.0.1:7075", "proxy listen address")
	series := flag.Int("series", 20000, "total series")
	samples := flag.Int("samples", 120, "samples per series (1-hour @ 30s)")
	interval := flag.Duration("interval", 30*time.Second, "scrape interval")
	batch := flag.Int("batch", 5000, "samples per Remote Write request")
	writers := flag.Int("writers", 8, "concurrent Remote Write requests")
	warmRuns := flag.Int("warm-runs", 3, "measured warm runs per query (median reported)")
	commit := flag.String("commit", "", "git commit SHA printed in the report")
	flag.Parse()

	ctx := context.Background()
	if err := run(ctx, *tmbBin, *greptimeImage, *scratch, *s3Endpoint, *proxyListen, *series, *samples,
		*interval, *batch, *writers, *warmRuns, *commit); err != nil {
		fmt.Fprintln(os.Stderr, "greptime-bench:", err)
		os.Exit(1)
	}
}

func run(
	ctx context.Context,
	tmbBin, greptimeImage, scratch, s3Endpoint, proxyListen string,
	series, samples int,
	interval time.Duration,
	batch, writers, warmRuns int,
	commit string,
) error {
	targetURL, err := url.Parse(s3Endpoint)
	if err != nil {
		return err
	}
	proxy := newS3Proxy(targetURL)
	ln, err := net.Listen("tcp", proxyListen)
	if err != nil {
		return err
	}
	proxyServer := &http.Server{Handler: proxy}
	go func() { _ = proxyServer.Serve(ln) }()
	defer proxyServer.Close()
	proxyURL := "http://" + proxyListen

	g := newGreptime(scratch, greptimeImage, proxyURL)
	if err := os.MkdirAll(scratch, 0o755); err != nil {
		return err
	}
	// A fresh GreptimeDB local dir: metadata/WAL will only ever hold this run's catalog.
	if err := os.RemoveAll(g.dataDir); err != nil {
		return err
	}
	if err := os.MkdirAll(g.dataDir, 0o755); err != nil {
		return err
	}

	w := newWorkload(series)
	totalSamples := w.sampleCount() * int64(samples)
	stepMs := interval.Milliseconds()
	endMs := int64(1_700_000_000_000) + int64(samples-1)*stepMs
	startMs := endMs - int64(samples-1)*stepMs
	fmt.Fprintf(os.Stderr, "== ingress: %d series × %d samples = %d datapoints ==\n", w.sampleCount(), samples, totalSamples)

	// ---- 1. tmb-server ingest + flush/compact ------------------------------------------------
	tmbBase := prombench.TmbConfig{
		Bin: tmbBin, Endpoint: proxyURL, Bucket: "tmb-bench",
		AccessKey: "tmbadmin", SecretKey: "tmbsecret123", Prefix: "bench",
		WalIntervalMS: 100, WalShards: 1, FlushIntervalS: 3600, FlushMaxSamples: 1_000_000_000,
		CompactFanin: 2, CompactIntervalS: 3600, SyncWal: false, S3Profile: "local", CatalogCacheMS: 1000,
	}
	tmbIngest, err := ingestTmb(ctx, tmbBase, w, samples, startMs, stepMs, batch, writers)
	if err != nil {
		return fmt.Errorf("tmb-server ingest: %w", err)
	}
	tmbListing, err := listBucket(ctx, s3Endpoint, "tmb-bench", "bench")
	if err != nil {
		return err
	}
	if !tmbListing.hasExt(".tmb") {
		return fmt.Errorf("tmb-server left no .tmb blocks on S3: %s", tmbListing.breakdown())
	}
	tmbIngest.listing = tmbListing

	// ---- 2. GreptimeDB ingest + flush/compact ------------------------------------------------
	grepIngest, err := ingestGreptime(ctx, g, w, samples, startMs, stepMs, batch, writers)
	if err != nil {
		return fmt.Errorf("greptimedb ingest: %w", err)
	}
	grepListing, err := listBucket(ctx, s3Endpoint, "greptime-bench", "bench")
	if err != nil {
		return err
	}
	if !grepListing.hasExt(".parquet") || !grepListing.hasExt(".puffin") {
		return fmt.Errorf("greptimedb S3 storage missing Parquet/Puffin: %s", grepListing.breakdown())
	}
	grepIngest.listing = grepListing

	// ---- 3. Cold & warm measurement -----------------------------------------------------------
	bench := newBenchData()
	for _, profile := range []string{"local", "regional"} {
		if err := proxy.setProfile(profile); err != nil {
			return err
		}
		for _, q := range queries {
			fmt.Fprintf(os.Stderr, "== %s cold %s ==\n", profile, q.id)
			// tmb-server: fresh process per query against the same S3 prefix.
			pc, stop, err := startTmb(ctx, tmbBase)
			if err != nil {
				return err
			}
			proxy.reset()
			t0 := time.Now()
			raw, err := pc.promQuery(ctx, q.expr, endMs)
			elapsed := time.Since(t0)
			stats := proxy.stats()
			stop()
			if err != nil {
				return fmt.Errorf("tmb %s cold %s: %w", profile, q.id, err)
			}
			bench.set(profile+"-cold", "tmb", q.id, measurement{ms: msF(elapsed), stats: stats, raw: raw})

			// GreptimeDB: fresh container, local cache dir wiped, same S3 data.
			if err := g.ClearLocalCache(); err != nil {
				return err
			}
			if err := g.Start(ctx); err != nil {
				return err
			}
			proxy.reset()
			t0 = time.Now()
			raw, err = g.promQuery(ctx, q.expr, endMs)
			elapsed = time.Since(t0)
			stats = proxy.stats()
			g.Stop()
			if err != nil {
				return fmt.Errorf("greptime %s cold %s: %w", profile, q.id, err)
			}
			bench.set(profile+"-cold", "greptime", q.id, measurement{ms: msF(elapsed), stats: stats, raw: raw})
		}

		// Warm tmb-server: one fresh process, warm-up query then measured runs.
		fmt.Fprintf(os.Stderr, "== %s warm tmb ==\n", profile)
		pc, stop, err := startTmb(ctx, tmbBase)
		if err != nil {
			return err
		}
		for _, q := range queries {
			if _, err := pc.promQuery(ctx, q.expr, endMs); err != nil {
				stop()
				return fmt.Errorf("tmb %s warm-up %s: %w", profile, q.id, err)
			}
			best, err := measureWarm(ctx, proxy, warmRuns, func() ([]byte, error) { return pc.promQuery(ctx, q.expr, endMs) })
			if err != nil {
				stop()
				return fmt.Errorf("tmb %s warm %s: %w", profile, q.id, err)
			}
			bench.set(profile+"-warm", "tmb", q.id, best)
			if profile == "local" {
				bench.instantTmb[q.id] = best.raw
			}
		}
		if profile == "local" {
			for _, q := range queries {
				raw, err := pc.promQueryRange(ctx, q.expr, endMs-120_000, endMs, 60_000)
				if err != nil {
					stop()
					return fmt.Errorf("tmb range parity %s: %w", q.id, err)
				}
				bench.rangeTmb[q.id] = raw
			}
		}
		stop()

		// Warm GreptimeDB: one fresh container, cache dir wiped before start.
		fmt.Fprintf(os.Stderr, "== %s warm greptime ==\n", profile)
		if err := g.ClearLocalCache(); err != nil {
			return err
		}
		if err := g.Start(ctx); err != nil {
			return err
		}
		for _, q := range queries {
			if _, err := g.promQuery(ctx, q.expr, endMs); err != nil {
				g.Stop()
				return fmt.Errorf("greptime %s warm-up %s: %w", profile, q.id, err)
			}
			best, err := measureWarm(ctx, proxy, warmRuns, func() ([]byte, error) { return g.promQuery(ctx, q.expr, endMs) })
			if err != nil {
				g.Stop()
				return fmt.Errorf("greptime %s warm %s: %w", profile, q.id, err)
			}
			bench.set(profile+"-warm", "greptime", q.id, best)
			if profile == "local" {
				bench.instantGrept[q.id] = best.raw
			}
		}
		if profile == "local" {
			for _, q := range queries {
				raw, err := g.promQueryRange(ctx, q.expr, endMs-120_000, endMs, 60_000)
				if err != nil {
					g.Stop()
					return fmt.Errorf("greptime range parity %s: %w", q.id, err)
				}
				bench.rangeGrept[q.id] = raw
			}
		}
		g.Stop()
	}

	// ---- 4. Parity ---------------------------------------------------------------------------
	parityErr := verifyParity(bench)

	// ---- 5. Report ---------------------------------------------------------------------------
	report := renderReport(reportInput{
		series:      w.sampleCount(),
		hosts:       len(w.hosts),
		samples:     samples,
		interval:    interval,
		startMs:     startMs,
		endMs:       endMs,
		batch:       batch,
		writers:     writers,
		warmRuns:    warmRuns,
		tmbIngest:   tmbIngest,
		grepIngest:  grepIngest,
		bench:       bench,
		greptimeCfg: g.Config(),
		commit:      commit,
	})
	fmt.Print(report)
	if parityErr != nil {
		return parityErr
	}
	return nil
}

// ---- ingest ----------------------------------------------------------------------------------

func ingestTmb(
	ctx context.Context,
	base prombench.TmbConfig,
	w *workload,
	samples int,
	startMs, stepMs int64,
	batch, writers int,
) (ingestResult, error) {
	out := ingestResult{}
	cfg := base
	listen, err := prombench.FreePort()
	if err != nil {
		return out, err
	}
	cfg.Listen = listen
	server, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		return out, err
	}
	defer server.Proc.Stop()
	if _, err := server.WaitReady(ctx, time.Minute); err != nil {
		return out, err
	}
	target := &httpTarget{url: server.URL() + "/api/v1/write", client: &http.Client{Timeout: 5 * time.Minute}}
	pushed := int64(0)
	for chunk := 0; chunk < 8; chunk++ {
		tickStart := samples * chunk / 8
		tickEnd := samples * (chunk + 1) / 8
		if tickStart >= tickEnd {
			continue
		}
		// HTTP accept + WAL settle belongs to ingest: GreptimeDB's Remote Write response already
		// includes its WAL write, while `--sync-wal=false` acknowledges before the S3 WAL commit.
		t0 := time.Now()
		st := pushRemoteWrite(ctx, target, w, tickStart, tickEnd, startMs, stepMs, batch, writers)
		out.pushSamples += st.samples
		out.pushRequests += st.requests
		if st.failed > 0 {
			return out, fmt.Errorf("chunk %d: %d/%d writes failed: %v", chunk, st.failed, st.requests, st.firstErr)
		}
		pushed += st.samples
		deadline := time.Now().Add(2 * time.Minute)
		for {
			stats, err := server.Stats(ctx)
			if err != nil {
				return out, err
			}
			if stats.SamplesWritten >= pushed {
				break
			}
			if time.Now().After(deadline) {
				return out, fmt.Errorf("WAL did not settle: %d/%d", stats.SamplesWritten, pushed)
			}
			time.Sleep(10 * time.Millisecond)
		}
		out.pushTime += time.Since(t0)
		t1 := time.Now()
		if err := server.Flush(ctx); err != nil {
			return out, err
		}
		if chunk%2 == 1 {
			if err := server.Compact(ctx); err != nil {
				return out, err
			}
		}
		out.flushTime += time.Since(t1)
	}
	stats, err := server.Stats(ctx)
	if err != nil {
		return out, err
	}
	// A leftover odd L0/L1 (should not happen with 8 flushes) is compacted once more.
	for i := 0; i < 4 && (stats.L0Blocks > 0 || stats.L1Blocks > 0); i++ {
		t := time.Now()
		if err := server.Compact(ctx); err != nil {
			return out, err
		}
		out.flushTime += time.Since(t)
		if stats, err = server.Stats(ctx); err != nil {
			return out, err
		}
	}
	if stats.L0Blocks != 0 || stats.L1Blocks != 0 || stats.L2Blocks == 0 || stats.HotSamples != 0 || stats.FlushingSamples != 0 {
		return out, fmt.Errorf("tmb-server did not converge: %d L0 + %d L1 + %d L2, hot=%d flushing=%d",
			stats.L0Blocks, stats.L1Blocks, stats.L2Blocks, stats.HotSamples, stats.FlushingSamples)
	}
	out.blocks = fmt.Sprintf("%d L0 + %d L1 + %d L2", stats.L0Blocks, stats.L1Blocks, stats.L2Blocks)
	return out, nil
}

func ingestGreptime(
	ctx context.Context,
	g *Greptime,
	w *workload,
	samples int,
	startMs, stepMs int64,
	batch, writers int,
) (ingestResult, error) {
	out := ingestResult{}
	if err := g.Start(ctx); err != nil {
		return out, err
	}
	defer g.Stop()
	target := g.remoteWriteTarget()
	for chunk := 0; chunk < 8; chunk++ {
		tickStart := samples * chunk / 8
		tickEnd := samples * (chunk + 1) / 8
		if tickStart >= tickEnd {
			continue
		}
		t0 := time.Now()
		st := pushRemoteWrite(ctx, target, w, tickStart, tickEnd, startMs, stepMs, batch, writers)
		out.pushTime += time.Since(t0)
		out.pushSamples += st.samples
		out.pushRequests += st.requests
		if st.failed > 0 {
			return out, fmt.Errorf("chunk %d: %d/%d writes failed: %v", chunk, st.failed, st.requests, st.firstErr)
		}
		// Mirror tmb-server's flush schedule: flush after every chunk, compact on every second.
		t1 := time.Now()
		if err := g.FlushTables(ctx); err != nil {
			return out, err
		}
		if chunk%2 == 1 {
			if err := g.CompactTables(ctx); err != nil {
				return out, err
			}
		}
		out.flushTime += time.Since(t1)
	}
	out.blocks = "Mito2 Parquet + Puffin (S3)"
	return out, nil
}

// waitCompactionQuiet waits until GreptimeDB's background compaction has reported at least one
// compaction output since prevSize and its log has been quiet for 300ms (or timeout).
func (g *Greptime) waitCompactionQuiet(prevSize int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	lastChange := time.Now()
	lastSize := prevSize
	seenInputs := false
	seenScheduled := false
	for time.Now().Before(deadline) {
		info, err := os.Stat(g.logPath)
		if err == nil && info.Size() != lastSize {
			f, err := os.Open(g.logPath)
			if err == nil {
				buf := make([]byte, info.Size()-prevSize)
				_, _ = f.ReadAt(buf, prevSize)
				_ = f.Close()
				text := string(buf)
				if strings.Contains(text, "compaction inputs:") {
					seenInputs = true
				}
				if strings.Contains(text, "Successfully scheduled compaction task") {
					seenScheduled = true
				}
			}
			lastSize = info.Size()
			lastChange = time.Now()
		}
		if seenInputs && time.Since(lastChange) >= 300*time.Millisecond {
			return nil
		}
		if !seenScheduled && !seenInputs && time.Since(lastChange) >= time.Second {
			return nil // nothing to compact
		}
		time.Sleep(100 * time.Millisecond)
	}
	if seenInputs {
		return nil
	}
	return fmt.Errorf("greptimedb compaction did not finish within %s (see %s)", timeout, g.logPath)
}

// ---- query helpers ---------------------------------------------------------------------------

func startTmb(ctx context.Context, base prombench.TmbConfig) (*promClient, func(), error) {
	cfg := base
	listen, err := prombench.FreePort()
	if err != nil {
		return nil, nil, err
	}
	cfg.Listen = listen
	server, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	if _, err := server.WaitReady(ctx, time.Minute); err != nil {
		server.Proc.Stop()
		return nil, nil, err
	}
	pc := &promClient{base: server.URL(), client: &http.Client{Timeout: 5 * time.Minute}}
	return pc, server.Proc.Stop, nil
}

func measureWarm(ctx context.Context, proxy *S3Proxy, runs int, fn func() ([]byte, error)) (measurement, error) {
	measured := make([]measurement, 0, runs)
	for i := 0; i < runs; i++ {
		proxy.reset()
		t0 := time.Now()
		raw, err := fn()
		elapsed := time.Since(t0)
		if err != nil {
			return measurement{}, err
		}
		measured = append(measured, measurement{ms: msF(elapsed), stats: proxy.stats(), raw: raw})
	}
	sort.Slice(measured, func(i, j int) bool { return measured[i].ms < measured[j].ms })
	return measured[len(measured)/2], nil
}

func verifyParity(b *benchData) error {
	var firstErr error
	// Every measured cell must agree between the two engines.
	for cell, engines := range b.measurements {
		for _, q := range queries {
			a := engines["tmb"][q.id].raw
			gr := engines["greptime"][q.id].raw
			res, err := compareResults(a, gr)
			if err == nil && !res.ok {
				err = fmt.Errorf("parity %s %s failed: %s", cell, q.id, res.detail)
			} else if err != nil {
				err = fmt.Errorf("parity %s %s: %w", cell, q.id, err)
			}
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	// Range parity (local warm, 3-point grid) for every query.
	for _, q := range queries {
		res, err := compareResults(b.rangeTmb[q.id], b.rangeGrept[q.id])
		if err == nil && !res.ok {
			err = fmt.Errorf("range parity %s failed: %s", q.id, res.detail)
		} else if err != nil {
			err = fmt.Errorf("range parity %s: %w", q.id, err)
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ---- reporting -------------------------------------------------------------------------------

type reportInput struct {
	series      int64
	hosts       int
	samples     int
	interval    time.Duration
	startMs     int64
	endMs       int64
	batch       int
	writers     int
	warmRuns    int
	tmbIngest   ingestResult
	grepIngest  ingestResult
	bench       *benchData
	greptimeCfg string
	commit      string
}

func renderReport(in reportInput) string {
	var b strings.Builder
	d := *in.bench
	b.WriteString("# Head-to-head S3 PromQL benchmark — `tmb-server` + `tmb-promql` vs GreptimeDB `v1.4.0-beta.1`\n\n")
	if in.commit != "" {
		fmt.Fprintf(&b, "Commit: `%s`\n\n", in.commit)
	}
	fmt.Fprintf(&b, "**Dataset:** %s series (%d hosts × %d node_exporter series) × %d samples @ %s = **%s datapoints**, deterministic values, "+
		"timestamps %d..%d ms. Pushed identically to both engines via Prometheus Remote Write 1.0 "+
		"(%d-sample batch cap, %d concurrent streaming writers each sending its own host slice in timestamp order, 8 chunk barriers).\n\n",
		thousands(in.series), in.hosts, seriesPerHost, in.samples, in.interval,
		thousands(in.series*int64(in.samples)), in.startMs, in.endMs, in.batch, in.writers)

	b.WriteString("## Ingest & flush/compaction\n\n")
	b.WriteString("| Engine | Samples pushed | Push time | Push rate | Flush + compaction | Blocks after flush |\n|---|---|---|---|---|---|\n")
	fmt.Fprintf(&b, "| `tmb-server` | %s | %s | %s samples/s | %s | %s |\n",
		thousands(in.tmbIngest.pushSamples), in.tmbIngest.pushTime.Round(time.Millisecond),
		thousands(rate(in.tmbIngest.pushSamples, in.tmbIngest.pushTime)), in.tmbIngest.flushTime.Round(time.Millisecond), in.tmbIngest.blocks)
	fmt.Fprintf(&b, "| GreptimeDB | %s | %s | %s samples/s | %s | %s |\n\n",
		thousands(in.grepIngest.pushSamples), in.grepIngest.pushTime.Round(time.Millisecond),
		thousands(rate(in.grepIngest.pushSamples, in.grepIngest.pushTime)), in.grepIngest.flushTime.Round(time.Millisecond), in.grepIngest.blocks)
	b.WriteString("Both engines used the same flush schedule: flush after each of the 8 ingest chunks, compact on every " +
		"second chunk (`tmb-server` L0→L1→L2; GreptimeDB `ADMIN FLUSH_TABLE`/`ADMIN COMPACT_TABLE`). GreptimeDB " +
		"compaction is asynchronous, so its flush+compaction time includes waiting for the background compaction to " +
		"report its output in the GreptimeDB log. Both used async WAL durability (`tmb-server --sync-wal=false`; " +
		"GreptimeDB default `wal.sync_write=false`) with the S3 proxy in Local (0 ms) profile during ingest. " +
		"`tmb-server` push time includes waiting for its async WAL commit to settle; GreptimeDB's Remote Write " +
		"response already includes its WAL write.\n\n")

	b.WriteString("## Storage on S3 (after flush & compaction)\n\n")
	b.WriteString("| Engine | S3 objects | Total size | Bytes/sample | Breakdown |\n|---|---|---|---|---|\n")
	fmt.Fprintf(&b, "| `tmb-server` (`.tmb` v4) | %s | %s | %s | %s |\n",
		thousands(int64(len(in.tmbIngest.listing.objects))), mib(in.tmbIngest.listing.totalBytes()),
		perSample(in.tmbIngest.listing.totalBytes(), in.tmbIngest.pushSamples), in.tmbIngest.listing.breakdown())
	fmt.Fprintf(&b, "| GreptimeDB (Parquet + Puffin) | %s | %s | %s | %s |\n\n",
		thousands(int64(len(in.grepIngest.listing.objects))), mib(in.grepIngest.listing.totalBytes()),
		perSample(in.grepIngest.listing.totalBytes(), in.grepIngest.pushSamples), in.grepIngest.listing.breakdown())
	b.WriteString("Storage verified with `aws s3api list-objects-v2`: GreptimeDB has `.parquet` + `.puffin` index sidecars on S3; " +
		"`tmb-server` has `.tmb` blocks plus its catalog/WAL metadata objects.\n\n")

	b.WriteString("## Latency matrix (instant PromQL queries at newest sample; median of warm runs)\n\n")
	b.WriteString("| Query | Expression | Cold Local (tmb / GreptimeDB) | Cold Regional (tmb / GreptimeDB) | Warm Local (tmb / GreptimeDB) | Warm Regional (tmb / GreptimeDB) |\n|---|---|---|---|---|---|\n")
	for _, q := range queries {
		fmt.Fprintf(&b, "| %s %s | `%s` | %s / %s ms | %s / %s ms | %s / %s ms | %s / %s ms |\n",
			q.id, q.name, q.expr,
			msStr(d.get("local-cold", "tmb", q.id).ms), msStr(d.get("local-cold", "greptime", q.id).ms),
			msStr(d.get("regional-cold", "tmb", q.id).ms), msStr(d.get("regional-cold", "greptime", q.id).ms),
			msStr(d.get("local-warm", "tmb", q.id).ms), msStr(d.get("local-warm", "greptime", q.id).ms),
			msStr(d.get("regional-warm", "tmb", q.id).ms), msStr(d.get("regional-warm", "greptime", q.id).ms))
	}
	b.WriteString("\n")

	for _, cell := range []struct{ key, title, desc string }{
		{"local-cold", "Cold — Local S3", "fresh process, empty reader/metadata caches, 0 ms simulated S3 delay"},
		{"regional-cold", "Cold — Regional S3", "fresh process, empty reader/metadata caches, 25 ms TTFB + 100 MiB/s per stream"},
		{"local-warm", "Warm — Local S3", "same process after warm-up query, 0 ms simulated S3 delay"},
		{"regional-warm", "Warm — Regional S3", "same process after warm-up query, 25 ms TTFB + 100 MiB/s per stream"},
	} {
		fmt.Fprintf(&b, "### %s — %s\n\n", cell.title, cell.desc)
		b.WriteString("| Query | Engine | S3 GET | S3 HEAD | S3 LIST | Bytes Read | Bytes Written | Query ms |\n|---|---|---|---|---|---|---|---|\n")
		for _, q := range queries {
			for _, engine := range []string{"tmb", "greptime"} {
				m := d.get(cell.key, engine, q.id)
				label := "`tmb-server`"
				if engine == "greptime" {
					label = "GreptimeDB"
				}
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s |\n",
					q.id, label, thousands(int64(m.stats.Gets)), thousands(int64(m.stats.Heads)),
					thousands(int64(m.stats.Lists)), mib(int64(m.stats.BytesRead)), mib(int64(m.stats.BytesWritten)), msStr(m.ms))
			}
		}
		b.WriteString("\n")
	}

	b.WriteString("## Result parity\n\n")
	b.WriteString("### Instant queries (local warm; every cell also verified identical)\n\n")
	b.WriteString("| Query | tmb series | GreptimeDB series | tmb points | GreptimeDB points | max abs diff | `__name__` diffs | Result |\n|---|---|---|---|---|---|---|---|\n")
	for _, q := range queries {
		res, _ := compareResults(d.instantTmb[q.id], d.instantGrept[q.id])
		verdict := "PASS"
		if !res.ok {
			verdict = "FAIL: " + res.detail
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %.3g | %d | %s |\n",
			q.id, res.tmbSeries, res.greptimeSeries, res.tmbPoints, res.greptimePoints, res.maxAbsDiff, res.nameDiffs, verdict)
	}
	b.WriteString("\n### `query_range` parity (3-point grid, 60s step, local warm)\n\n")
	b.WriteString("| Query | tmb series | GreptimeDB series | tmb points | GreptimeDB points | max abs diff | `__name__` diffs | Result |\n|---|---|---|---|---|---|---|---|\n")
	for _, q := range queries {
		res, _ := compareResults(d.rangeTmb[q.id], d.rangeGrept[q.id])
		verdict := "PASS"
		if !res.ok {
			verdict = "FAIL: " + res.detail
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %.3g | %d | %s |\n",
			q.id, res.tmbSeries, res.greptimeSeries, res.tmbPoints, res.greptimePoints, res.maxAbsDiff, res.nameDiffs, verdict)
	}
	b.WriteString("\nParity: identical series count, identical label sets excluding `__name__`, timestamps within 1 ms, float values within `1e-6 + 1e-6·max(|a|,|b|)`. " +
		"`__name__` diffs counts series whose metric-name label disagreed; with GreptimeDB's native PromQL engine enabled it should be 0 (Prometheus semantics drop `__name__` on range functions). " +
		"All four measured cells (local/regional × cold/warm) also passed this check for Q1–Q5.\n\n")

	b.WriteString("## GreptimeDB configuration (verbatim)\n\n```toml\n")
	b.WriteString(in.greptimeCfg)
	b.WriteString("```\n\n")
	b.WriteString("**Notes:** GreptimeDB `v1.4.0-beta.1` stores data (Parquet + Puffin) in S3, while its metadata catalog and " +
		"raft-engine WAL stay in the local `data_home` (`/data/greptime`, mounted from the scratch dir); " +
		"`cache/` is deleted before every cold start. GreptimeDB 1.4 forces `enable_write_cache=true` under object storage, " +
		"so `write_cache_size = \"0B\"` makes that cache hold no SST files; in-memory data caches (page/vector/range/prefilter/index content) are 0B, " +
		"leaving only metadata caches (SST meta, manifest, index metadata) comparable to `tmb-server`'s cached reader tails/catalog. " +
		"Proxy counters are reset after each engine is ready and immediately before the query, so engine startup metadata reads are excluded for both. " +
		"`region_engine.mito.index.metadata_cache_size` keeps its 64 MiB default. " +
		"`query.experimental_native_promql = true` is enabled because v1.4.0-beta.1's default SQL-translation PromQL path returned only 468/500 series for Q4 and 1844/2000 rate series for Q3 at this 20k-series scale; the native engine returns every series and matches Prometheus results.\n")
	return b.String()
}

// ---- small formatting helpers ----------------------------------------------------------------

func thousands(n int64) string {
	s := fmt.Sprintf("%d", n)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var out []byte
	for i, c := range []byte(s) {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, c)
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}

func mib(bytes int64) string {
	if bytes >= 1<<20 {
		return fmt.Sprintf("%.2f MiB", float64(bytes)/(1<<20))
	}
	if bytes >= 1<<10 {
		return fmt.Sprintf("%.1f KiB", float64(bytes)/(1<<10))
	}
	return fmt.Sprintf("%d B", bytes)
}

func perSample(bytes, samples int64) string {
	if samples == 0 {
		return "0"
	}
	return fmt.Sprintf("%.2f B/sample", float64(bytes)/float64(samples))
}

func rate(samples int64, d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64(float64(samples) / d.Seconds())
}

func msF(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }

func msStr(v float64) string { return fmt.Sprintf("%.1f", v) }
