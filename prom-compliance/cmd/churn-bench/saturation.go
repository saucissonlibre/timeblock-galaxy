package main

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"

	"prom-compliance/prombench"
)

// phase1Mode is one Phase 1 configuration: how many independent WALs the server runs and whether a
// write is acknowledged only once its fragment is on S3.
type phase1Mode struct {
	// key is the `--modes` name and the suffix of the run's S3 prefix.
	key    string
	name   string
	shards int
	sync   bool
}

// phase1Modes are the three write paths worth comparing, by `--modes` name.
var phase1Modes = map[string]phase1Mode{
	"sync1":  {"sync1", "sync, 1 shard", 1, true},
	"sync8":  {"sync8", "sync, 8 shards", 8, true},
	"async8": {"async8", "async, 8 shards", 8, false},
}

// saturation is one WAL mode of Phase 1: an un-paced push for `--duration`, then a SIGKILL and a
// restart that has to hand every pushed sample back.
type saturation struct {
	mode      phase1Mode
	writers   int
	batch     int
	pushed    int64
	requests  int64
	failed    int64
	elapsed   time.Duration
	latencies []time.Duration
	cpu       procSample
	before    prombench.Stats
	after     prombench.Stats
	recovery  time.Duration
	recovered int64
	objects   int
	bytes     int64
}

// runSaturation drives every writer flat out — no ticker, no sleep, no shared tick barrier — and
// measures the ingest the server actually sustains, then crashes it and counts the samples back.
func runSaturation(ctx context.Context, r run, m phase1Mode) (saturation, error) {
	cfg, err := r.serverConfig(r.prefix + "-sat-" + m.key)
	if err != nil {
		return saturation{}, err
	}
	cfg.SyncWal = m.sync
	cfg.WalShards = m.shards
	// Fast block plumbing: the point is the write path under a live flush + compaction loop.
	cfg.FlushIntervalS = 2
	cfg.FlushMaxSamples = 250_000
	cfg.CompactFanin = 2
	cfg.CompactIntervalS = 3

	server, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		return saturation{}, err
	}
	defer server.Proc.Stop()
	if _, err := server.WaitReady(ctx, time.Minute); err != nil {
		return saturation{}, fmt.Errorf("tmb-server: %w", err)
	}

	out := saturation{mode: m, writers: r.writers, batch: r.batch}
	w := newWorkload(r.series)
	writers := w.split(r.writers)
	// The server's own CPU time and memory, read either side of exactly the push window.
	beforeCPU, err := readProc(server.Proc.PID())
	if err != nil {
		return out, fmt.Errorf("sample tmb-server: %w", err)
	}
	start := time.Now()
	startMs := start.UnixMilli()
	deadline := start.Add(r.duration)
	var wg sync.WaitGroup
	for _, sw := range writers {
		wg.Add(1)
		go func(sw *streamWriter) {
			defer wg.Done()
			sw.stream(ctx, server, deadline, startMs, r.batch, r.churnEvery, r.churnPct)
		}(sw)
	}
	wg.Wait()
	out.elapsed = time.Since(start)
	afterCPU, err := readProc(server.Proc.PID())
	if err != nil {
		return out, fmt.Errorf("sample tmb-server after the push: %w", err)
	}
	out.cpu = procSample{cpuSeconds: afterCPU.cpuSeconds - beforeCPU.cpuSeconds, rssBytes: afterCPU.rssBytes}
	for _, sw := range writers {
		out.pushed += sw.samples
		out.requests += sw.requests
		out.failed += sw.failed
		out.latencies = append(out.latencies, sw.latencies...)
	}
	if out.failed > 0 {
		return out, fmt.Errorf("%s: %d of %d Remote Write requests failed", m.name, out.failed, out.requests)
	}

	// `--sync-wal=false` acks before the group commit lands: wait for the WAL, then crash.
	if err := settle(ctx, server, out.pushed); err != nil {
		return out, err
	}
	if out.before, err = server.Stats(ctx); err != nil {
		return out, err
	}

	// Phase 3: SIGKILL, restart against the same prefix, count every sample back.
	server.Proc.Kill()
	_ = server.Proc.Wait()
	restarted, err := prombench.StartTmbServer(ctx, cfg)
	if err != nil {
		return out, err
	}
	defer restarted.Proc.Stop()
	if out.recovery, err = restarted.WaitReady(ctx, 2*time.Minute); err != nil {
		return out, fmt.Errorf("restart: %w", err)
	}
	out.recovered, err = countSamples(ctx, restarted, w)
	if err != nil {
		return out, err
	}
	if out.recovered != out.pushed {
		return out, fmt.Errorf("%s: lost %d of %d samples across SIGKILL (%d recovered)",
			m.name, out.pushed-out.recovered, out.pushed, out.recovered)
	}
	if err := restarted.Flush(ctx); err != nil {
		return out, err
	}
	if err := restarted.Compact(ctx); err != nil {
		return out, err
	}
	if out.after, err = restarted.Stats(ctx); err != nil {
		return out, err
	}
	out.objects, out.bytes, err = cfg.S3Usage()
	return out, err
}

// countSamples asks the server itself for every sample of every metric the workload wrote.
func countSamples(ctx context.Context, server *prombench.Tmb, w *workload) (int64, error) {
	var total int64
	end := time.Now().Add(24 * time.Hour).UnixMilli()
	for _, name := range w.metrics() {
		samples, _, _, err := server.ReadCount(ctx, name, 0, end)
		if err != nil {
			return 0, err
		}
		total += samples
	}
	return total, nil
}

// perSecond is `samples / elapsed`.
func (s saturation) perSecond() float64 { return float64(s.pushed) / s.elapsed.Seconds() }

// cores is how many CPUs the server itself burned over the push window.
func (s saturation) cores() float64 { return s.cpu.cpuSeconds / s.elapsed.Seconds() }

// markdown renders every WAL mode of Phase 1 side by side.
func saturationTable(runs []saturation) string {
	var b strings.Builder
	b.WriteString("| Metric |")
	for _, r := range runs {
		fmt.Fprintf(&b, " `%s` |", r.mode.name)
	}
	b.WriteString("\n|---|")
	for range runs {
		b.WriteString("---|")
	}
	b.WriteString("\n")
	row := func(label string, value func(saturation) string) {
		fmt.Fprintf(&b, "| %s |", label)
		for _, r := range runs {
			fmt.Fprintf(&b, " %s |", value(r))
		}
		b.WriteString("\n")
	}
	row("WAL shards / sync", func(s saturation) string {
		return fmt.Sprintf("%d / `--sync-wal=%t`", s.mode.shards, s.mode.sync)
	})
	row("Streaming writers", func(s saturation) string {
		return fmt.Sprintf("%d independent, ≤%d samples each", s.writers, s.batch)
	})
	row("Push window", func(s saturation) string { return fmt.Sprintf("%.1f s, barrier-free", s.elapsed.Seconds()) })
	row("Samples pushed", func(s saturation) string { return thousands(s.pushed) })
	row("**Sustained ingest**", func(s saturation) string {
		return fmt.Sprintf("**%s samples/s**", thousands(int64(s.perSecond())))
	})
	row(fmt.Sprintf("**`tmb-server` CPU (of %d vCPUs)**", runtime.NumCPU()), func(s saturation) string {
		return fmt.Sprintf("**%.2f cores**", s.cores())
	})
	row("**Efficiency**", func(s saturation) string {
		if s.cores() <= 0 {
			return "**n/a**"
		}
		return fmt.Sprintf("**%s samples/s/core**", thousands(int64(s.perSecond()/s.cores())))
	})
	row("**Server RSS**", func(s saturation) string { return "**" + mib(s.cpu.rssBytes) + "**" })
	row("Remote Write requests / failed", func(s saturation) string {
		return fmt.Sprintf("%s / %d", thousands(s.requests), s.failed)
	})
	row("Remote Write p50 / p95", func(s saturation) string {
		return fmt.Sprintf("%s / %s", millis(quantile(s.latencies, 0.50).Microseconds()), millis(quantile(s.latencies, 0.95).Microseconds()))
	})
	row("WAL fragments written / GC'd", func(s saturation) string {
		return fmt.Sprintf("%s / %s", thousands(s.after.Wal.FragmentsWritten), thousands(s.after.Wal.CompactedThroughSeq))
	})
	row("L0 flushes / compactions", func(s saturation) string {
		return fmt.Sprintf("%s / %s", thousands(s.before.Flushes+s.after.Flushes), thousands(s.before.Compactions+s.after.Compactions))
	})
	row("Live blocks before the crash", func(s saturation) string {
		return fmt.Sprintf("%d L0 + %d L1 + %d L2", s.before.L0Blocks, s.before.L1Blocks, s.before.L2Blocks)
	})
	row("Unflushed at the crash", func(s saturation) string {
		return fmt.Sprintf("%s samples in %s fragments", thousands(s.before.HotSamples+s.before.FlushingSamples), thousands(s.before.Wal.Fragments))
	})
	row("**SIGKILL → ready**", func(s saturation) string { return "**" + millis(s.recovery.Microseconds()) + "**" })
	row("**Samples recovered**", func(s saturation) string {
		if s.recovered == s.pushed {
			return fmt.Sprintf("**%s / %s (0 lost)**", thousands(s.recovered), thousands(s.pushed))
		}
		return fmt.Sprintf("**%s / %s (%+d)**", thousands(s.recovered), thousands(s.pushed), s.recovered-s.pushed)
	})
	row("Final S3 footprint", func(s saturation) string {
		return fmt.Sprintf("%s in %s objects (%s B/sample)", mib(s.bytes), thousands(int64(s.objects)), perSample(s.bytes, s.pushed))
	})
	return b.String()
}

func (w *workload) name() string {
	return fmt.Sprintf("%d-series workload", len(w.hosts)*len(w.templates))
}
