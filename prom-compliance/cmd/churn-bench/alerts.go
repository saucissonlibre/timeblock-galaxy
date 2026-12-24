package main

import (
	"context"
	"fmt"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"

	"prom-compliance/prombench"
)

// alert is one real node_exporter alert expression, adapted from
// VictoriaMetrics/prometheus-benchmark's `alerts.yaml`.
type alert struct {
	name string
	expr string
}

var alerts = []alert{
	{"cpu utilization", `100 * (1 - avg by(instance) (rate(node_cpu_seconds_total{mode="idle"}[1m]))) > 90`},
	{"memory pressure", `(node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes) / node_memory_MemTotal_bytes > 0.9`},
	{"disk almost full", `(1 - node_filesystem_avail_bytes{fstype!~"tmpfs|overlay"} / node_filesystem_size_bytes{fstype!~"tmpfs|overlay"}) * 100 > 85`},
	{"network receive", `rate(node_network_receive_bytes_total{device!="lo"}[1m]) * 8 > 1e8`},
	{"disk io time", `avg by(instance) (rate(node_disk_io_time_seconds_total[1m])) > 0.9`},
	{"target down", `up == 0`},
}

// xray is one PromQL alert query as both sides saw it: the Prometheus round trip, and the Remote
// Reads it took to answer it, summed (a PromQL query can fan out into more than one read).
type xray struct {
	alert    string
	promqlMs float64
	reads    int
	serverMs float64
	catalog  float64
	scan     float64
	s3io     float64
	merge    float64
	encode   float64
	gets     int64
	bytes    int64
	blocks   int64
	series   int64
	samples  int64
}

// measureAlert runs one alert expression and reads back the traces of every Remote Read it caused:
// the server side of the X-ray comes from `GET /-/queries`, not from guesswork.
func measureAlert(
	ctx context.Context,
	api v1.API,
	server *prombench.Tmb,
	subject alert,
	at time.Time,
) (xray, error) {
	before, err := server.Queries(ctx)
	if err != nil {
		return xray{}, err
	}
	last := before.MaxID()
	start := time.Now()
	if _, _, _, err := api.Query(ctx, subject.expr, at); err != nil {
		return xray{}, fmt.Errorf("%s: %w", subject.name, err)
	}
	out := xray{alert: subject.name, promqlMs: float64(time.Since(start).Microseconds()) / 1000}
	after, err := server.Queries(ctx)
	if err != nil {
		return xray{}, err
	}
	for _, t := range after.Since(last) {
		out.reads++
		out.serverMs += t.TotalMs
		out.catalog += t.CatalogMs
		out.scan += t.ScanMs
		out.s3io += t.S3IoMs
		out.merge += t.MergeMs
		out.encode += t.EncodeMs
		out.gets += t.S3Gets
		out.bytes += t.S3Bytes
		out.blocks += t.BlocksScanned
		out.series += t.SeriesReturned
		out.samples += t.SamplesReturned
	}
	if out.reads == 0 {
		return out, fmt.Errorf("%s: no Remote Read reached the server", subject.name)
	}
	return out, nil
}

// p50 of a set of measurements of the same query: the median of every field, field by field.
func medianXray(runs []xray) xray {
	if len(runs) == 0 {
		return xray{}
	}
	out := runs[0]
	pick := func(f func(xray) float64) float64 {
		values := make([]float64, len(runs))
		for i, r := range runs {
			values[i] = f(r)
		}
		sortFloats(values)
		return values[int(float64(len(values)-1)*0.5)]
	}
	pickInt := func(f func(xray) int64) int64 {
		values := make([]float64, len(runs))
		for i, r := range runs {
			values[i] = float64(f(r))
		}
		sortFloats(values)
		median := values[int(float64(len(values)-1)*0.5)]
		return int64(median + 0.5)
	}
	out.promqlMs = pick(func(r xray) float64 { return r.promqlMs })
	out.serverMs = pick(func(r xray) float64 { return r.serverMs })
	out.catalog = pick(func(r xray) float64 { return r.catalog })
	out.scan = pick(func(r xray) float64 { return r.scan })
	out.s3io = pick(func(r xray) float64 { return r.s3io })
	out.merge = pick(func(r xray) float64 { return r.merge })
	out.encode = pick(func(r xray) float64 { return r.encode })
	out.gets = pickInt(func(r xray) int64 { return r.gets })
	out.bytes = pickInt(func(r xray) int64 { return r.bytes })
	out.blocks = pickInt(func(r xray) int64 { return r.blocks })
	out.series = pickInt(func(r xray) int64 { return r.series })
	out.samples = pickInt(func(r xray) int64 { return r.samples })
	out.reads = int(pickInt(func(r xray) int64 { return int64(r.reads) }))
	return out
}
