package main

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/prometheus/prompb"
)

// seriesPerHost is one node_exporter target: 4 CPUs × 6 modes, 2 memory gauges, 3 filesystems ×
// 2 gauges, 2 network devices × 2 counters, 2 disks, load and up.
const seriesPerHost = 40

// template is one node_exporter series without any host label.
type template struct {
	name   string
	labels []prompb.Label
	value  func(host, tick int) float64
}

func pairs(kv ...string) []prompb.Label {
	labels := make([]prompb.Label, 0, len(kv)/2)
	for i := 0; i < len(kv); i += 2 {
		labels = append(labels, prompb.Label{Name: kv[i], Value: kv[i+1]})
	}
	sort.Slice(labels, func(a, b int) bool { return labels[a].Name < labels[b].Name })
	return labels
}

// nodeExporter is the metric set a node_exporter target exposes, shaped like the real exporter.
func nodeExporter() []template {
	var templates []template
	add := func(name string, labels []prompb.Label, value func(host, tick int) float64) {
		templates = append(templates, template{name: name, labels: labels, value: value})
	}
	for cpu := 0; cpu < 4; cpu++ {
		for _, mode := range []string{"idle", "user", "system", "iowait", "irq", "softirq"} {
			// A cumulative counter: idle dominates, the rest share the remaining time.
			busy := 0.03
			if mode == "idle" {
				busy = -0.85
			}
			add("node_cpu_seconds_total", pairs("cpu", strconv.Itoa(cpu), "mode", mode), func(host, tick int) float64 {
				return float64(tick) + busy*float64(tick) + float64(cpu)
			})
		}
	}
	for _, size := range []struct {
		name  string
		total float64
	}{{"node_memory_MemTotal_bytes", 16 << 30}, {"node_memory_MemAvailable_bytes", 6 << 30}} {
		add(size.name, nil, func(host, tick int) float64 {
			return size.total + 1e6*float64(tick%60)
		})
	}
	for _, fs := range []struct{ mountpoint, fstype string }{
		{"/", "ext4"}, {"/data", "xfs"}, {"/var/log", "ext4"},
	} {
		add("node_filesystem_size_bytes", pairs("mountpoint", fs.mountpoint, "fstype", fs.fstype),
			func(host, tick int) float64 { return 100 << 30 })
		add("node_filesystem_avail_bytes", pairs("mountpoint", fs.mountpoint, "fstype", fs.fstype),
			func(host, tick int) float64 { return float64(40<<30) - 1e5*float64(tick) })
	}
	for _, device := range []string{"eth0", "eth1"} {
		add("node_network_receive_bytes_total", pairs("device", device),
			func(host, tick int) float64 { return float64(tick) * (1e6 + 1e3*float64(host%97)) })
		add("node_network_transmit_bytes_total", pairs("device", device),
			func(host, tick int) float64 { return float64(tick) * (5e5 + 1e3*float64(host%89)) })
	}
	for _, device := range []string{"sda", "nvme0n1"} {
		add("node_disk_io_time_seconds_total", pairs("device", device),
			func(host, tick int) float64 { return 0.1*float64(tick) + float64(host%7) })
	}
	add("node_load1", nil, func(host, tick int) float64 { return 0.5 + 0.4*float64(tick%10)/10 })
	add("up", nil, func(host, tick int) float64 { return 1 })
	return templates
}

// host is one scrape target: its series label sets, rebuilt when the host is churned.
type host struct {
	name string
	// idx is the host's position in the whole workload: the values of its series depend on it.
	idx    int
	labels [][]prompb.Label
}

// workload generates the churn: `hosts` targets whose names are replaced one churn round at a time,
// exactly like the prometheus-benchmark chart replaces pods.
type workload struct {
	templates []template
	hosts     []host
}

func newWorkload(series int) *workload {
	w := &workload{templates: nodeExporter()}
	w.hosts = make([]host, series/len(w.templates))
	for i := range w.hosts {
		w.hosts[i] = newHost(w.templates, fmt.Sprintf("host-%05d", i), i)
	}
	return w
}

func newHost(templates []template, name string, idx int) host {
	h := host{name: name, idx: idx, labels: make([][]prompb.Label, len(templates))}
	for i, tmpl := range templates {
		labels := make([]prompb.Label, 0, len(tmpl.labels)+3)
		labels = append(labels, prompb.Label{Name: "__name__", Value: tmpl.name})
		labels = append(labels, tmpl.labels...)
		labels = append(labels, prompb.Label{Name: "instance", Value: name}, prompb.Label{Name: "job", Value: "node"})
		sort.Slice(labels, func(a, b int) bool { return labels[a].Name < labels[b].Name })
		h.labels[i] = labels
	}
	return h
}

// churn replaces `percent` of the hosts with new instances: their old series stop, the new ones
// start, and the active series count stays where it was.
func (w *workload) churn(percent int, generation int) {
	replace := len(w.hosts) * percent / 100
	offset := generation * replace
	for i := 0; i < replace; i++ {
		idx := (offset + i) % len(w.hosts)
		w.hosts[idx] = newHost(w.templates, fmt.Sprintf("host-%02d-%05d", generation, i), idx)
	}
}

// split hands each of `writers` streaming writers its own copy of a disjoint slice of the hosts, so
// no writer ever waits for another and a churn touches only the slice of the writer that owns it.
func (w *workload) split(writers int) []*streamWriter {
	writers = max(1, min(writers, len(w.hosts)))
	out := make([]*streamWriter, writers)
	for i := range out {
		lo, hi := i*len(w.hosts)/writers, (i+1)*len(w.hosts)/writers
		hosts := make([]host, hi-lo)
		copy(hosts, w.hosts[lo:hi])
		out[i] = &streamWriter{id: i, templates: w.templates, hosts: hosts}
	}
	return out
}

// streamWriter pushes its own slice of the workload flat out: no ticker, no barrier, no writer
// waiting for the tick of another. Every series it writes keeps a strictly increasing timestamp.
type streamWriter struct {
	// id keeps the names of the hosts it churns distinct from every other writer's.
	id         int
	templates  []template
	hosts      []host
	tick       int
	generation int
	samples    int64
	requests   int64
	failed     int64
	latencies  []time.Duration
}

// stream pushes back-to-back Remote Write requests until the deadline, `batch` samples at a time,
// and re-churns its own hosts on the way. It returns how many samples it pushed in total.
func (s *streamWriter) stream(
	ctx context.Context,
	server writeRemote,
	deadline time.Time,
	startMs int64,
	batch int,
	churnEvery time.Duration,
	churnPct int,
) {
	// One sample per owned series per tick, so a batch of `batch` samples spans a few ticks and the
	// server sees multiple samples of the same series in one request, like a real remote write.
	perTick := len(s.hosts) * len(s.templates)
	if perTick == 0 {
		return
	}
	ticks := max(1, batch/perTick)
	lastChurn := time.Now()
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if time.Since(lastChurn) >= churnEvery && churnPct > 0 {
			s.churn(churnPct)
			lastChurn = time.Now()
		}
		series := s.batch(ticks, startMs)
		start := time.Now()
		if _, err := server.WriteRemote(ctx, series); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.requests++
			s.failed++
			continue
		}
		s.requests++
		s.samples += int64(len(series) * ticks)
		s.latencies = append(s.latencies, time.Since(start))
	}
}

// batch builds the next `ticks` samples of every series this writer owns.
func (s *streamWriter) batch(ticks int, startMs int64) []prompb.TimeSeries {
	first := s.tick + 1
	s.tick += ticks
	out := make([]prompb.TimeSeries, 0, len(s.hosts)*len(s.templates))
	for _, h := range s.hosts {
		for i, tmpl := range s.templates {
			samples := make([]prompb.Sample, ticks)
			for t := range samples {
				tick := first + t
				samples[t] = prompb.Sample{Value: tmpl.value(h.idx, tick), Timestamp: startMs + int64(tick)}
			}
			out = append(out, prompb.TimeSeries{Labels: h.labels[i], Samples: samples})
		}
	}
	return out
}

// churn replaces `percent` of this writer's own hosts: it owns its slice, so no other writer can
// see the change and no lock is needed.
func (s *streamWriter) churn(percent int) {
	s.generation++
	replace := len(s.hosts) * percent / 100
	for i := 0; i < replace; i++ {
		idx := (s.generation*replace + i) % len(s.hosts)
		name := fmt.Sprintf("host-w%02d-g%02d-%05d", s.id, s.generation, i)
		s.hosts[idx] = newHost(s.templates, name, idx)
	}
}

// samples builds every active series at `tick`, in Remote Write batches of `batch` samples.
func (w *workload) samples(tick int, timestamp int64, batch int) [][]prompb.TimeSeries {
	all := make([]prompb.TimeSeries, 0, len(w.hosts)*len(w.templates))
	for h := range w.hosts {
		for i, tmpl := range w.templates {
			all = append(all, prompb.TimeSeries{
				Labels:  w.hosts[h].labels[i],
				Samples: []prompb.Sample{{Value: tmpl.value(w.hosts[h].idx, tick), Timestamp: timestamp}},
			})
		}
	}
	batches := make([][]prompb.TimeSeries, 0, (len(all)+batch-1)/batch)
	for start := 0; start < len(all); start += batch {
		batches = append(batches, all[start:min(start+batch, len(all))])
	}
	return batches
}

// push sends every batch through `writers` concurrent Remote Write requests and records each round
// trip.
type pushResult struct {
	samples   int64
	requests  int64
	failed    int64
	latencies []time.Duration
}

func push(ctx context.Context, server writeRemote, batches [][]prompb.TimeSeries, writers int) pushResult {
	jobs := make(chan []prompb.TimeSeries)
	results := make(chan pushResult, len(batches))
	var wg sync.WaitGroup
	for range min(writers, len(batches)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range jobs {
				start := time.Now()
				_, err := server.WriteRemote(ctx, batch)
				if err != nil {
					results <- pushResult{requests: 1, failed: 1}
					continue
				}
				results <- pushResult{samples: int64(len(batch)), requests: 1, latencies: []time.Duration{time.Since(start)}}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, batch := range batches {
			jobs <- batch
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	var out pushResult
	for r := range results {
		out.samples += r.samples
		out.requests += r.requests
		out.failed += r.failed
		out.latencies = append(out.latencies, r.latencies...)
	}
	return out
}

type writeRemote interface {
	WriteRemote(ctx context.Context, series []prompb.TimeSeries) (time.Duration, error)
}

// metrics lists every metric name the workload writes, for the recovery count.
func (w *workload) metrics() []string {
	seen := map[string]bool{}
	var names []string
	for _, tmpl := range w.templates {
		if !seen[tmpl.name] {
			seen[tmpl.name] = true
			names = append(names, tmpl.name)
		}
	}
	return names
}

// quantile of a latency slice, 0 when it is empty (the same index convention as the server's).
func quantile(latencies []time.Duration, q float64) time.Duration {
	if len(latencies) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return sorted[int(float64(len(sorted)-1)*q)]
}
