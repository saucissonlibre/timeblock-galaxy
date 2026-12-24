package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

// seriesPerHost is one node_exporter target: 4 CPUs × 6 modes, 2 memory gauges, 3 filesystems ×
// 2 gauges, 2 network devices × 2 counters, 2 disks, load and up.
const seriesPerHost = 40

type template struct {
	name   string
	labels []prompb.Label
	value  func(hostIdx, tick int) float64
}

func pairs(kv ...string) []prompb.Label {
	labels := make([]prompb.Label, 0, len(kv)/2)
	for i := 0; i < len(kv); i += 2 {
		labels = append(labels, prompb.Label{Name: kv[i], Value: kv[i+1]})
	}
	sort.Slice(labels, func(a, b int) bool { return labels[a].Name < labels[b].Name })
	return labels
}

// nodeExporter is the deterministic node_exporter-shaped metric set both engines ingest.
func nodeExporter() []template {
	var templates []template
	add := func(name string, labels []prompb.Label, value func(hostIdx, tick int) float64) {
		templates = append(templates, template{name: name, labels: labels, value: value})
	}
	for cpu := 0; cpu < 4; cpu++ {
		for _, mode := range []string{"idle", "user", "system", "iowait", "irq", "softirq"} {
			busy := 0.03
			if mode == "idle" {
				busy = -0.85
			}
			add("node_cpu_seconds_total", pairs("cpu", strconv.Itoa(cpu), "mode", mode), func(hostIdx, tick int) float64 {
				return float64(tick) + busy*float64(tick) + float64(cpu)
			})
		}
	}
	for _, size := range []struct {
		name  string
		total float64
	}{{"node_memory_MemTotal_bytes", 16 << 30}, {"node_memory_MemAvailable_bytes", 6 << 30}} {
		add(size.name, nil, func(hostIdx, tick int) float64 {
			return size.total + 1e6*float64(tick%60)
		})
	}
	for _, fs := range []struct{ mountpoint, fstype string }{
		{"/", "ext4"}, {"/data", "xfs"}, {"/var/log", "ext4"},
	} {
		add("node_filesystem_size_bytes", pairs("mountpoint", fs.mountpoint, "fstype", fs.fstype),
			func(hostIdx, tick int) float64 { return 100 << 30 })
		add("node_filesystem_avail_bytes", pairs("mountpoint", fs.mountpoint, "fstype", fs.fstype),
			func(hostIdx, tick int) float64 { return float64(40<<30) - 1e5*float64(tick) })
	}
	for _, device := range []string{"eth0", "eth1"} {
		add("node_network_receive_bytes_total", pairs("device", device),
			func(hostIdx, tick int) float64 { return float64(tick) * (1e6 + 1e3*float64(hostIdx%97)) })
		add("node_network_transmit_bytes_total", pairs("device", device),
			func(hostIdx, tick int) float64 { return float64(tick) * (5e5 + 1e3*float64(hostIdx%89)) })
	}
	for _, device := range []string{"sda", "nvme0n1"} {
		add("node_disk_io_time_seconds_total", pairs("device", device),
			func(hostIdx, tick int) float64 { return 0.1*float64(tick) + float64(hostIdx%7) })
	}
	add("node_load1", nil, func(hostIdx, tick int) float64 { return 0.5 + 0.4*float64(tick%10)/10 })
	add("up", nil, func(hostIdx, tick int) float64 {
		// Every 50th host is down, so Q5 (`up == 0`) has a deterministic non-empty result.
		if hostIdx%50 == 7 {
			return 0
		}
		return 1
	})
	return templates
}

type hostSeries struct {
	idx    int
	labels [][]prompb.Label
}

type workload struct {
	templates []template
	hosts     []hostSeries
}

func newWorkload(series int) *workload {
	hosts := series / seriesPerHost
	templates := nodeExporter()
	// seriesPerHost must match the template count.
	if len(templates) != seriesPerHost {
		panic("node_exporter template count mismatch")
	}
	w := &workload{templates: templates, hosts: make([]hostSeries, hosts)}
	for i := range w.hosts {
		name := fmt.Sprintf("host-%05d", i)
		labels := make([][]prompb.Label, len(templates))
		for j, tmpl := range templates {
			ls := make([]prompb.Label, 0, len(tmpl.labels)+3)
			ls = append(ls, prompb.Label{Name: "__name__", Value: tmpl.name})
			ls = append(ls, tmpl.labels...)
			ls = append(ls, prompb.Label{Name: "instance", Value: name}, prompb.Label{Name: "job", Value: "node"})
			sort.Slice(ls, func(a, b int) bool { return ls[a].Name < ls[b].Name })
			labels[j] = ls
		}
		w.hosts[i] = hostSeries{idx: i, labels: labels}
	}
	return w
}

// seriesRangeAt builds every series of hosts [hostLo, hostHi) at one tick; each carries one
// sample. Workers own disjoint host slices, so no series is ever written out of timestamp order.
func (w *workload) seriesRangeAt(hostLo, hostHi, tick int, tsMs int64) []prompb.TimeSeries {
	out := make([]prompb.TimeSeries, 0, (hostHi-hostLo)*len(w.templates))
	for _, h := range w.hosts[hostLo:hostHi] {
		for i, tmpl := range w.templates {
			out = append(out, prompb.TimeSeries{
				Labels:  h.labels[i],
				Samples: []prompb.Sample{{Timestamp: tsMs, Value: tmpl.value(h.idx, tick)}},
			})
		}
	}
	return out
}

func (w *workload) sampleCount() int64 {
	return int64(len(w.hosts) * len(w.templates))
}

// remoteWriter is a Prometheus Remote Write 1.0 target.
type remoteWriter interface {
	WriteRemote(ctx context.Context, series []prompb.TimeSeries) error
}

type pushStats struct {
	samples  int64
	requests int64
	failed   int64
	firstErr error
}

// pushRemoteWrite pushes ticks [tickStart, tickEnd) through `writers` concurrent streaming
// writers. Each writer owns a disjoint slice of hosts and sends its ticks in ascending order,
// so every series arrives in timestamp order (like a real Prometheus remote-write shard). Both
// engines are driven by this exact same function.
func pushRemoteWrite(
	ctx context.Context,
	target remoteWriter,
	w *workload,
	tickStart, tickEnd int,
	startMs, intervalMs int64,
	batch, writers int,
) pushStats {
	writers = max(1, min(writers, len(w.hosts)))
	var samples, requests, failed atomic.Int64
	var mu sync.Mutex
	var firstErr error

	var wg sync.WaitGroup
	for wid := 0; wid < writers; wid++ {
		lo := wid * len(w.hosts) / writers
		hi := (wid + 1) * len(w.hosts) / writers
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for tick := tickStart; tick < tickEnd; tick++ {
				ts := startMs + int64(tick)*intervalMs
				all := w.seriesRangeAt(lo, hi, tick, ts)
				for start := 0; start < len(all); start += batch {
					end := min(start+batch, len(all))
					batchSeries := all[start:end]
					requests.Add(1)
					if err := target.WriteRemote(ctx, batchSeries); err != nil {
						failed.Add(1)
						mu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						mu.Unlock()
						continue
					}
					samples.Add(int64(len(batchSeries)))
				}
			}
		}(lo, hi)
	}
	wg.Wait()
	return pushStats{samples: samples.Load(), requests: requests.Load(), failed: failed.Load(), firstErr: firstErr}
}

// httpTarget is any engine exposing `/v1/prometheus/write`-style Remote Write 1.0.
type httpTarget struct {
	url    string
	client *http.Client
}

func (t *httpTarget) WriteRemote(ctx context.Context, series []prompb.TimeSeries) error {
	body, err := (&prompb.WriteRequest{Timeseries: series}).Marshal()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(snappy.Encode(nil, body)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return &statusError{code: resp.StatusCode, body: string(raw)}
	}
	return nil
}

type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string {
	return "remote write HTTP " + strconv.Itoa(e.code) + ": " + e.body
}
