// Package promcompliance runs the official CNCF `prometheus/compliance/promql` suite against
// `tmb-server`: a scraper pushes the suite's replay over Remote Write into tmb-server, and a
// scrape-less Prometheus answers every query through Remote Read from the `.tmb` blocks on S3.
package promcompliance

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/prometheus/compliance/promql"

	"prom-compliance/prombench"
)

// prometheusTarget is stock Prometheus scraping into its own local TSDB: the reference target,
// shaped exactly like upstream's `prometheus{}`.
type prometheusTarget struct {
	name   string
	binary string
}

func (p prometheusTarget) Name() string { return p.name }

func (p prometheusTarget) Run(ctx context.Context, opts promql.Options) error {
	dir, err := os.MkdirTemp("", "promql-"+p.name+"-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	config := prombench.ReferenceScrapeConfig(opts.ScrapeInterval, opts.ScrapeTargetJobName, opts.ScrapeTargetHostPort)
	proc, err := prombench.StartPrometheus(ctx, dir, p.binary, p.name, config, opts.QueryHostPort)
	if err != nil {
		return err
	}
	defer proc.Stop()
	select {
	case <-ctx.Done():
		return nil
	case <-proc.Exited():
		return fmt.Errorf("reference Prometheus exited: %v", proc.Wait())
	}
}

// tmbTarget is the target under test: tmb-server on live local S3, written over Remote Write and
// read by a query Prometheus whose local TSDB never holds a single sample.
type tmbTarget struct {
	name string
	// binary is this checkout's `target/release/tmb-server`, prometheus the stock release whose
	// remote read answers every query.
	binary     string
	prometheus string
}

func (o tmbTarget) Name() string { return o.name }

func (o tmbTarget) Run(ctx context.Context, opts promql.Options) error {
	dir, err := os.MkdirTemp("", "tmb-compliance-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	cfg, err := prombench.DefaultTmbConfig(o.binary, fmt.Sprintf("tmb-compliance-%d", time.Now().UnixNano()))
	if err != nil {
		return err
	}
	// Its stderr carries the only trace of a failed background flush or compaction.
	if dump := os.Getenv("TMB_DUMP_DIR"); dump != "" {
		if err := os.MkdirAll(dump, 0o755); err != nil {
			return err
		}
		f, err := os.Create(filepath.Join(dump, "tmb-server.log"))
		if err != nil {
			return err
		}
		defer f.Close()
		cfg.Log = f
	}
	// The server gets its own lifetime: the suite cancels `ctx` at teardown, and the dump below has
	// to reach a live server after that.
	serverCtx, stopServer := context.WithCancel(context.WithoutCancel(ctx))
	defer stopServer()
	server, err := prombench.StartTmbServer(serverCtx, cfg)
	if err != nil {
		return err
	}
	defer server.Proc.Stop()
	if _, err := server.WaitReady(ctx, time.Minute); err != nil {
		return fmt.Errorf("%w (is local S3 up? ./scripts/local-s3.sh start)", err)
	}

	// Write half: scrape the suite's replay server and remote-write every sample to tmb-server.
	scraper := &prombench.Scraper{
		TargetURL: "http://" + opts.ScrapeTargetHostPort + "/metrics",
		JobName:   opts.ScrapeTargetJobName,
		Interval:  opts.ScrapeInterval,
		Server:    server,
		Log:       os.Stderr,
	}
	// `TMB_FIXTURE_OUT` freezes this run's input for `TestReplayFrozenInput`.
	fixtureDir := os.Getenv("TMB_FIXTURE_OUT")
	if fixtureDir != "" {
		if err := os.MkdirAll(filepath.Join(fixtureDir, "payloads"), 0o755); err != nil {
			return err
		}
		os.Remove(filepath.Join(fixtureDir, "pushed.jsonl"))
		scraper.RecordDir = fixtureDir
		defer recordFixtureMeta(fixtureDir, scraper, opts)
	}
	scraperErr := make(chan error, 1)
	scraperCtx, stopScraper := context.WithCancel(ctx)
	defer stopScraper()
	go func() { scraperErr <- scraper.Run(scraperCtx) }()

	// Wait for the whole replay to be in `.tmb` blocks before any query runs, so every result the
	// suite compares is served from S3, never from the hot memtable.
	stats, err := waitIngested(ctx, server, scraper)
	if err != nil {
		return err
	}
	if stats.HotSamples != 0 {
		return fmt.Errorf("hot memtable still holds %d samples after the flush", stats.HotSamples)
	}
	// The proof that every query below reads `.tmb` blocks on S3, not the hot memtable.
	fmt.Printf("tmb-target GET /-/stats before querying: %d samples written, %d flushes, %d compactions, "+
		"%d L0 + %d L1 blocks on S3, hot=%d flushing=%d, wal{next_seq=%d compacted_through=%d fragments=%d}\n",
		stats.SamplesWritten, stats.Flushes, stats.Compactions, stats.L0Blocks, stats.L1Blocks,
		stats.HotSamples, stats.FlushingSamples, stats.Wal.NextSeq, stats.Wal.CompactedThroughSeq, stats.Wal.Fragments)

	// Read half: zero scrape configs, so an empty local TSDB and `remote_read` for everything.
	query, err := prombench.StartPrometheus(ctx, dir, o.prometheus, "query",
		prombench.QueryConfig(server.URL()+"/api/v1/read"), opts.QueryHostPort)
	if err != nil {
		return err
	}
	defer query.Stop()
	// The server keeps only the newest 1000 traces, so collect every trace as it appears: that is the
	// only record of what a query actually read.
	stopTraces := collectQueryTraces(ctx, server)
	defer stopTraces()

	select {
	case <-ctx.Done():
		dumpServerState(server)
		return nil
	case err := <-scraperErr:
		return fmt.Errorf("scraper stopped: %w", err)
	case <-query.Exited():
		return fmt.Errorf("query Prometheus exited: %v", query.Wait())
	}
}

// collectQueryTraces appends every new `GET /-/queries` trace to `$TMB_DUMP_DIR/queries.jsonl`.
// The returned func stops it.
func collectQueryTraces(ctx context.Context, server *prombench.Tmb) func() {
	dir := os.Getenv("TMB_DUMP_DIR")
	if dir == "" {
		return func() {}
	}
	f, err := os.Create(filepath.Join(dir, "queries.jsonl"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "collect traces: %v\n", err)
		return func() {}
	}
	pollCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer f.Close()
		// Ids are reserved before a query runs and its trace is pushed after it finishes, so traces
		// arrive almost, not exactly, in id order: remember what was written rather than a watermark.
		seen := map[uint64]bool{}
		for {
			select {
			case <-pollCtx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
			queryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			log, err := server.Queries(queryCtx)
			cancel()
			if err != nil {
				continue
			}
			for _, trace := range log.Recent {
				if seen[trace.ID] {
					continue
				}
				body, err := json.Marshal(trace)
				if err != nil {
					continue
				}
				seen[trace.ID] = true
				fmt.Fprintf(f, "%s\n", body)
			}
		}
	}()
	return func() {
		stop()
		<-done
	}
}

// recordFixtureMeta closes a frozen fixture at teardown (`TMB_FIXTURE_OUT`).
func recordFixtureMeta(dir string, scraper *prombench.Scraper, opts promql.Options) {
	if err := prombench.WriteFixtureMeta(dir, opts.ScrapeInterval, opts.ScrapeTargetJobName); err != nil {
		fmt.Fprintf(os.Stderr, "record fixture %s: %v\n", dir, err)
	}
}

// dumpServerState writes `GET /-/stats` and `GET /-/queries` to $TMB_DUMP_DIR, so a failed run's
// per-query traces (blocks scanned, series and samples returned) survive the server's teardown.
func dumpServerState(server *prombench.Tmb) {
	dir := os.Getenv("TMB_DUMP_DIR")
	if dir == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, name := range []string{"stats", "queries"} {
		body, err := server.Raw(ctx, "/-/"+name)
		if err != nil {
			fmt.Fprintf(os.Stderr, "dump %s: %v\n", name, err)
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, name+".json"), body, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "dump %s: %v\n", name, err)
		}
	}
}

// waitIngested waits until the scrape replay is over and every sample it carried has been
// acknowledged by the store, then flushes so the hot memtable is empty before any query runs.
//
// The end of the input is the replayer serving an empty exposition, reported by the scraper after it
// has pushed the preceding scrape: an explicit signal. The previous version inferred it from "the
// newest `demo_num_cpus` timestamp has not moved for a second", which silently declares the ingest
// over whenever one push stalls (`wal_interval_ms` group commits under load), and the queries then
// compare a store that is still filling up against a reference that already has everything.
func waitIngested(ctx context.Context, server *prombench.Tmb, scraper *prombench.Scraper) (prombench.Stats, error) {
	select {
	case <-ctx.Done():
		return prombench.Stats{}, ctx.Err()
	case <-scraper.Done():
	case <-time.After(5 * time.Minute):
		return prombench.Stats{}, fmt.Errorf("scrape replay did not finish: %s", scraper.TargetURL)
	}
	// Flush until the hot buffer is empty. The scraper keeps scraping at the suite's 15 ms interval
	// and every scrape appends its own `up` sample, so one can land between the flush and the check:
	// retry, and accept only a buffer smaller than a single scrape once the retries are spent.
	var stats prombench.Stats
	for attempt := 0; ; attempt++ {
		if err := server.Flush(ctx); err != nil {
			return prombench.Stats{}, err
		}
		now, err := server.Stats(ctx)
		if err != nil {
			return now, err
		}
		stats = now
		if stats.Flushes < 1 || stats.L0Blocks+stats.L1Blocks < 1 {
			return stats, fmt.Errorf("no `.tmb` block on S3 yet: %d flushes, %d L0, %d L1",
				stats.Flushes, stats.L0Blocks, stats.L1Blocks)
		}
		if stats.HotSamples == 0 || (attempt == 5 && stats.HotSamples <= maxLiveScrapeSamples) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	return stats, nil
}

// maxLiveScrapeSamples is one scrape's worth of the scraper's own series: the only samples that may
// still be in the hot memtable, because the scraper never stops scraping.
const maxLiveScrapeSamples = 100
