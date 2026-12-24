package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"

	"prom-compliance/prombench"
)

// history is Phase 2: a realistic hour of node_exporter data, compacted into one L2 `.tmb` block
// on S3, then queried through stock Prometheus under two simulated buckets.
type history struct {
	r        run
	ticks    int
	pushed   int64
	requests int64
	failed   int64
	ingest   time.Duration
	stats    prombench.Stats
	objects  int
	bytes    int64
	newestMs int64
	profiles []profileXray
}

// profileXray is one simulated bucket: the alert X-ray cold (a fresh server, no open readers) and
// warm (five runs of every alert, readers and catalog already hot).
type profileXray struct {
	profile  string
	desc     string
	recovery time.Duration
	cold     []xray
	warm     []xray
	s3Get    prombench.OpLatency
	blocks   string
}

// runHistory ingests the hour under the plain local bucket, compacts it to L2, then reopens the
// same prefix once per profile: a restart against existing blocks is also how a real server boots.
func runHistory(ctx context.Context, r run) (history, error) {
	out := history{r: r}
	cfg, err := r.serverConfig(r.prefix + "-hist")
	if err != nil {
		return out, err
	}
	// The benchmark drives flushes and compactions itself, so the timers stay out of the way.
	cfg.FlushIntervalS = 3600
	cfg.FlushMaxSamples = 1_000_000_000
	cfg.CompactIntervalS = 3600
	cfg.CompactFanin = 2
	// Async WAL for the bulk import; `settle` waits for it before every flush.
	cfg.SyncWal = false

	server, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		return out, err
	}
	// Every server this phase starts, stopped once (Stop is idempotent) on the way out.
	var servers []*prombench.Tmb
	servers = append(servers, server)
	defer func() {
		for _, s := range servers {
			s.Proc.Stop()
		}
	}()
	if _, err := server.WaitReady(ctx, time.Minute); err != nil {
		return out, err
	}

	w := newWorkload(r.historySeries)
	out.ticks = r.historySamples
	out.newestMs = time.Now().Add(-r.historyInterval).UnixMilli()
	startMs := out.newestMs - int64(r.historySamples-1)*r.historyInterval.Milliseconds()
	churnEvery := r.historySamples / 10 // ten churn rounds across the hour
	ingestStart := time.Now()
	flushes := 0
	for tick := 0; tick < r.historySamples; tick++ {
		if tick > 0 && tick%churnEvery == 0 {
			w.churn(r.churnPct, tick/churnEvery)
		}
		ts := startMs + int64(tick)*r.historyInterval.Milliseconds()
		batch := push(ctx, server, w.samples(tick, ts, r.batch), r.writers)
		out.pushed += batch.samples
		out.requests += batch.requests
		out.failed += batch.failed
		// Eight flushes: every second one is an L1 block, and every second L1 is an L2 block, so
		// the hour ends as a couple of L2 `.tmb` blocks that a query scans in parallel.
		if (tick+1)%(r.historySamples/8) == 0 {
			if err := settle(ctx, server, out.pushed); err != nil {
				return out, err
			}
			if err := server.Flush(ctx); err != nil {
				return out, err
			}
			flushes++
			if flushes%2 == 0 {
				if err := server.Compact(ctx); err != nil {
					return out, err
				}
			}
		}
	}
	out.ingest = time.Since(ingestStart)
	if out.failed > 0 {
		return out, fmt.Errorf("%d of %d Remote Write requests failed", out.failed, out.requests)
	}
	// Whatever the quarter boundaries left behind (an L0 pair, say) is compacted here.
	for i := 0; i < 4; i++ {
		if err := server.Compact(ctx); err != nil {
			return out, err
		}
	}
	if out.stats, err = server.Stats(ctx); err != nil {
		return out, err
	}
	if out.stats.L2Blocks == 0 {
		return out, fmt.Errorf("no L2 block after compaction: %d L0 + %d L1 + %d L2",
			out.stats.L0Blocks, out.stats.L1Blocks, out.stats.L2Blocks)
	}
	if out.objects, out.bytes, err = cfg.S3Usage(); err != nil {
		return out, err
	}

	// One stock, scrape-less Prometheus answers every alert over Remote Read, before and after the
	// server restarts underneath it.
	dir, err := os.MkdirTemp("", "churn-bench-history-*")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(dir)
	queryPort, err := prombench.FreePort()
	if err != nil {
		return out, err
	}
	query, err := prombench.StartPrometheus(ctx, dir, r.prom, "query",
		prombench.QueryConfig(server.URL()+"/api/v1/read"), queryPort)
	if err != nil {
		return out, err
	}
	defer query.Stop()
	if err := prombench.WaitHTTPReady(ctx, "http://"+queryPort+"/-/ready", time.Minute); err != nil {
		return out, err
	}
	client, err := api.NewClient(api.Config{Address: "http://" + queryPort})
	if err != nil {
		return out, err
	}
	api := v1.NewAPI(client)
	at := time.UnixMilli(out.newestMs)

	for _, profile := range []string{"local", "regional"} {
		// A cold server: no reader cache, no catalog cache, no warm S3 connection pool.
		server.Proc.Stop()
		cold := cfg
		cold.S3Profile = profile
		server, err = prombench.StartTmbServer(ctx, cold)
		if err != nil {
			return out, err
		}
		servers = append(servers, server)
		measurement := profileXray{profile: profile, desc: profileDescription(profile)}
		if measurement.recovery, err = server.WaitReady(ctx, 2*time.Minute); err != nil {
			return out, fmt.Errorf("restart (%s): %w", profile, err)
		}
		if err := server.ResetQueries(ctx); err != nil {
			return out, err
		}
		for _, subject := range alerts {
			one, err := measureAlert(ctx, api, server, subject, at)
			if err != nil {
				return out, err
			}
			measurement.cold = append(measurement.cold, one)
		}
		// Warm: every alert `--alert-repeats` times, reported as the median of the runs.
		for _, subject := range alerts {
			runs := make([]xray, 0, r.alertRepeats)
			for i := 0; i < r.alertRepeats; i++ {
				one, err := measureAlert(ctx, api, server, subject, at)
				if err != nil {
					return out, err
				}
				runs = append(runs, one)
			}
			measurement.warm = append(measurement.warm, medianXray(runs))
		}
		stats, err := server.Stats(ctx)
		if err != nil {
			return out, err
		}
		measurement.s3Get = stats.S3.Get
		measurement.blocks = fmt.Sprintf("%d L0 + %d L1 + %d L2", stats.L0Blocks, stats.L1Blocks, stats.L2Blocks)
		out.profiles = append(out.profiles, measurement)
	}
	return out, nil
}

func profileDescription(profile string) string {
	switch profile {
	case "regional":
		return "simulated AWS S3 Standard: 25 ms TTFB, 100 MiB/s per stream"
	case "zonal":
		return "simulated AWS S3 Express One Zone: 3 ms TTFB, 250 MiB/s per stream"
	default:
		return "raw loopback `versitygw`, nothing added"
	}
}

// markdown renders Phase 2: the dataset, then both profiles' cold and warm X-ray tables.
func (h history) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Datasets: **%s series** (%d node_exporter hosts × %d series) × **%d samples** @ %s = **%s datapoints**, "+
		"%d%% host churn every %d samples, pushed over Remote Write in %s (%s requests, %d failed), "+
		"flushed %d× and compacted %d× while writing.\n\n",
		thousands(int64(h.r.historySeries)), h.r.historySeries/seriesPerHost, seriesPerHost,
		h.r.historySamples, h.r.historyInterval, thousands(h.pushed), h.r.churnPct,
		h.r.historySamples/10, h.ingest.Round(time.Millisecond), thousands(h.requests), h.failed,
		h.stats.Flushes, h.stats.Compactions)

	b.WriteString("| Storage | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Ingest time | %s (%s samples/s unpaced) |\n",
		h.ingest.Round(time.Millisecond), thousands(int64(float64(h.pushed)/h.ingest.Seconds())))
	fmt.Fprintf(&b, "| Live blocks after compaction | %d L0 + %d L1 + %d L2 |\n",
		h.stats.L0Blocks, h.stats.L1Blocks, h.stats.L2Blocks)
	fmt.Fprintf(&b, "| Hot / flushing at query time | %d / %d samples |\n", h.stats.HotSamples, h.stats.FlushingSamples)
	fmt.Fprintf(&b, "| S3 footprint (WAL cursor, catalog, blocks) | %s in %s objects |\n",
		mib(h.bytes), thousands(int64(h.objects)))
	fmt.Fprintf(&b, "| **1-hour S3 bytes/sample** | **%s B/sample** (%s datapoints) |\n",
		perSample(h.bytes, h.pushed), thousands(h.pushed))
	b.WriteString("\n")

	for _, p := range h.profiles {
		fmt.Fprintf(&b, "#### %s S3 — %s\n\n", capitalize(p.profile), p.desc)
		fmt.Fprintf(&b, "Restart against the same prefix: ready in %s, %s, S3 GET p50/p95 %s / %s over %s calls.\n\n",
			p.recovery.Round(time.Millisecond), p.blocks, msF(p.s3Get.P50Ms), msF(p.s3Get.P95Ms), thousands(p.s3Get.Calls))
		b.WriteString("Cold (fresh server, no open readers):\n\n")
		b.WriteString(xrayTable(p.cold))
		fmt.Fprintf(&b, "\nWarm (median of %d runs per alert):\n\n", h.r.alertRepeats)
		b.WriteString(xrayTable(p.warm))
		b.WriteString("\n")
	}
	return b.String()
}

// capitalize upper-cases the first letter of a profile name for a heading.
func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
