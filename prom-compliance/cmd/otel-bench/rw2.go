package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/golang/snappy"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
)

type rw2Result struct {
	histograms int
	written    int
	samples    int
	rawBytes   int
}

// buildRW2NativeHistRequest encodes a Remote Write 2.0 request carrying `n` native histogram
// datapoints for one series (schema 0, buckets [2,3] with counts 10 each -> p95 = 7.6 in .tmb's
// linear interpolation).
func buildRW2NativeHistRequest(endNS int64, n int) ([]byte, rw2Result, error) {
	symbols := []string{"", "__name__", metricRW2Hist, "job", "bench", "milliseconds"}
	spans := []writev2.BucketSpan{{Offset: 2, Length: 2}}
	deltas := []int64{10, 0}
	endMs := endNS / 1_000_000
	hists := make([]writev2.Histogram, 0, n)
	for j := 0; j < n; j++ {
		hists = append(hists, writev2.Histogram{
			Count:          &writev2.Histogram_CountInt{CountInt: 20},
			Sum:            20 * 5.5,
			Schema:         0,
			ZeroThreshold:  0,
			ZeroCount:      &writev2.Histogram_ZeroCountInt{ZeroCountInt: 0},
			PositiveSpans:  spans,
			PositiveDeltas: deltas,
			Timestamp:      endMs - int64(n-1-j)*15_000,
		})
	}
	req := writev2.Request{
		Symbols: symbols,
		Timeseries: []writev2.TimeSeries{{
			LabelsRefs: []uint32{1, 2, 3, 4},
			Histograms: hists,
			Metadata: writev2.Metadata{
				Type:    writev2.Metadata_METRIC_TYPE_HISTOGRAM,
				HelpRef: 0,
				UnitRef: 5,
			},
		}},
	}
	raw, err := req.Marshal()
	if err != nil {
		return nil, rw2Result{}, err
	}
	body := snappy.Encode(nil, raw)
	return body, rw2Result{histograms: len(hists)}, nil
}

func postRW2(ctx context.Context, client *http.Client, baseURL string, body []byte, res rw2Result) (rw2Result, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(body))
	if err != nil {
		return res, err
	}
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "2.0.0")
	resp, err := client.Do(req)
	if err != nil {
		return res, err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return res, fmt.Errorf("POST /api/v1/write (RW2): %s: %s", resp.Status, out)
	}
	res.rawBytes = len(body)
	if v := resp.Header.Get("X-Prometheus-Remote-Write-Histograms-Written"); v == "" {
		res.written = -1
	} else {
		n, err := strconv.Atoi(v)
		if err != nil {
			return res, fmt.Errorf("bad Histograms-Written header %q: %w", v, err)
		}
		res.written = n
	}
	if v := resp.Header.Get("X-Prometheus-Remote-Write-Samples-Written"); v != "" {
		res.samples, _ = strconv.Atoi(v)
	}
	return res, nil
}
