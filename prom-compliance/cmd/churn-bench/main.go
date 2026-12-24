// Command churn-bench reproduces the core workload of VictoriaMetrics/prometheus-benchmark
// locally, in three phases:
//
//  1. saturation: 64 independent streaming writers pushing node_exporter batches flat out (no
//     pacing, no shared tick barrier), once per WAL mode — 1 shard sync, 8 shards sync, 8 shards
//     async — with the server's own CPU cores and RSS measured over the push window, then a
//     SIGKILL that must lose nothing;
//  2. history: a realistic hour of node_exporter data (20k series × 240 samples, 10% churn)
//     flushed and compacted into one L2 `.tmb` block on S3, then queried through stock Prometheus
//     under a local and a simulated regional bucket, with the full per-query X-ray of every alert;
//  3. crash recovery: asserted, not printed — the run exits non-zero on a lost sample or a failed
//     write.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"prom-compliance/prombench"
)

func main() {
	bin := flag.String("tmb-server", "target/release/tmb-server", "tmb-server binary")
	prefix := flag.String("prefix", fmt.Sprintf("churn-%d", time.Now().Unix()), "S3 prefix of the run")
	phases := flag.String("phases", "1,2,3", "phases to run: 1 aka saturation, 2 history, 3 recovery (1 implies 3)")
	modes := flag.String("modes", "sync1,sync8,async8", "phase 1 modes: sync1, sync8, async8")
	series := flag.Int("series", 50000, "active series of phase 1")
	churnPct := flag.Int("churn", 10, "percent of hosts replaced every --churn-interval")
	churnEvery := flag.Duration("churn-interval", 10*time.Second, "target churn interval")
	duration := flag.Duration("duration", 15*time.Second, "how long phase 1 pushes, unpaced")
	batch := flag.Int("batch-samples", 5000, "samples per Remote Write request")
	writers := flag.Int("writers", 64, "independent streaming writers of phase 1")
	walIntervalMs := flag.Int("wal-interval-ms", 500, "group-commit interval of phase 1")
	catalogCacheMs := flag.Int("catalog-cache-ms", 1000, "catalog cache TTL of the server (0 = off)")
	historySeries := flag.Int("history-series", 20000, "active series of phase 2")
	historySamples := flag.Int("history-samples", 240, "samples per series of the 1-hour history")
	historyInterval := flag.Duration("history-interval", 15*time.Second, "scrape interval of the history")
	alertRepeats := flag.Int("alert-repeats", 5, "runs of every alert in the warm X-ray pass")
	flag.Parse()

	var prom string
	if wants(*phases, "2") {
		var err error
		if prom, err = prombench.PrometheusBinary(); err != nil {
			fatalf("stock Prometheus: %v", err)
		}
	}
	r := run{
		bin: *bin, prom: prom, prefix: *prefix,
		series: *series, churnPct: *churnPct, churnEvery: *churnEvery, duration: *duration,
		batch: *batch, writers: *writers, walInterval: *walIntervalMs, catalogCache: *catalogCacheMs,
		historySeries: *historySeries, historySamples: *historySamples, historyInterval: *historyInterval,
		alertRepeats: *alertRepeats,
	}
	ctx := context.Background()
	fmt.Printf("# tmb-server — saturation, 1-hour Local/Regional S3 X-ray and crash recovery\n\n")
	fmt.Printf("Every number below comes from the server itself (`/-/stats`, `/-/queries`) or from stock " +
		"Prometheus answering through Remote Read: no sample is ever served from the hot memtable, " +
		"and `S3 I/O` is the sum of the query's simulated+real S3 GET latencies, so it exceeds " +
		"`Scan` whenever the parallel block scans overlapped.\n\n")

	if wants(*phases, "1") {
		var runs []saturation
		for _, name := range strings.Split(*modes, ",") {
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			mode, ok := phase1Modes[name]
			if !ok {
				fatalf("phase 1: unknown mode %q (want sync1, sync8 or async8)", name)
			}
			fmt.Fprintf(os.Stderr, "== phase 1 (%s) ==\n", mode.name)
			out, err := runSaturation(ctx, r, mode)
			if err != nil {
				fatalf("phase 1 %s: %v", mode.name, err)
			}
			runs = append(runs, out)
		}
		fmt.Printf("## Phase 1 — barrier-free ingest saturation (%d series, %d%% churn every %s, %d writers, %s per mode)\n\n",
			r.series, r.churnPct, r.churnEvery, r.writers, r.duration)
		fmt.Print(saturationTable(runs))
		fmt.Print("\n")
	}

	if wants(*phases, "2") {
		fmt.Fprintf(os.Stderr, "== phase 2 (1-hour history, L2 compaction, Local vs Regional S3) ==\n")
		out, err := runHistory(ctx, r)
		if err != nil {
			fatalf("phase 2: %v", err)
		}
		fmt.Printf("## Phase 2 — realistic 1-hour history, L0→L1→L2 compaction, Local vs Regional S3\n\n")
		fmt.Print(out.markdown())
	}
}

func wants(phases, phase string) bool {
	for _, p := range strings.Split(phases, ",") {
		if strings.TrimSpace(p) == phase {
			return true
		}
	}
	return false
}

type run struct {
	bin    string
	prom   string
	prefix string
	// Phase 1.
	series     int
	churnPct   int
	churnEvery time.Duration
	duration   time.Duration
	// Shared write path.
	batch        int
	writers      int
	walInterval  int
	catalogCache int
	// Phase 2.
	historySeries   int
	historySamples  int
	historyInterval time.Duration
	alertRepeats    int
}

// serverConfig is one `tmb-server` on a fresh prefix, with the flags both phases need.
func (r run) serverConfig(prefix string) (prombench.TmbConfig, error) {
	cfg, err := prombench.DefaultTmbConfig(r.bin, prefix)
	if err != nil {
		return cfg, err
	}
	cfg.WalIntervalMS = r.walInterval
	cfg.CatalogCacheMS = r.catalogCache
	return cfg, nil
}

// settle waits until every pushed sample is in the WAL: with `--sync-wal=false` the write call
// returns long before the group commit reaches S3.
func settle(ctx context.Context, server *prombench.Tmb, pushed int64) error {
	deadline := time.Now().Add(5 * time.Minute)
	for {
		stats, err := server.Stats(ctx)
		if err != nil {
			return err
		}
		if stats.SamplesWritten >= pushed {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("WAL did not settle: %d of %d samples written", stats.SamplesWritten, pushed)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
