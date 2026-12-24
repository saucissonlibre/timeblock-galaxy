package prombench

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

// WriteRemote pushes one Prometheus Remote Write 1.0 batch and returns its round trip.
func (o *Tmb) WriteRemote(ctx context.Context, series []prompb.TimeSeries) (time.Duration, error) {
	body, err := (&prompb.WriteRequest{Timeseries: series}).Marshal()
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.URL()+"/api/v1/write",
		bytes.NewReader(snappy.Encode(nil, body)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")

	start := time.Now()
	resp, err := o.client.Do(req)
	if err != nil {
		return time.Since(start), err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		out, _ := io.ReadAll(resp.Body)
		return time.Since(start), fmt.Errorf("remote write: %s: %s", resp.Status, out)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return time.Since(start), err
}

// Read runs one Remote Read query and returns its series plus the HTTP status, so a rejected
// request can never look like an empty result.
func (o *Tmb) Read(ctx context.Context, matchers []*prompb.LabelMatcher, startMs, endMs int64) ([]prompb.TimeSeries, int, error) {
	reqBody, err := (&prompb.ReadRequest{
		Queries: []*prompb.Query{{
			StartTimestampMs: startMs,
			EndTimestampMs:   endMs,
			Matchers:         matchers,
		}},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_SAMPLES},
	}).Marshal()
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.URL()+"/api/v1/read", bytes.NewReader(snappy.Encode(nil, reqBody)))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Accept-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Read-Version", "0.1.0")

	resp, err := o.client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode/100 != 2 {
		return nil, resp.StatusCode, fmt.Errorf("remote read %s: %s", matchers, raw)
	}
	var readResp prompb.ReadResponse
	decoded, err := snappy.Decode(nil, raw)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if err := readResp.Unmarshal(decoded); err != nil {
		return nil, resp.StatusCode, err
	}
	var series []prompb.TimeSeries
	for _, result := range readResp.Results {
		for _, ts := range result.Timeseries {
			series = append(series, *ts)
		}
	}
	return series, resp.StatusCode, nil
}

// ReadCount asks tmb-server for every sample of one metric in [startMs, endMs] and reports how
// many came back, over how many series, and the newest timestamp among them. The ingest wait uses
// it as a progress signal; crash recovery compares the count with what the benchmark pushed.
func (o *Tmb) ReadCount(ctx context.Context, metric string, startMs, endMs int64) (samples, series, newestMs int64, err error) {
	timeseries, _, err := o.Read(ctx, []*prompb.LabelMatcher{
		{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: metric},
	}, startMs, endMs)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("remote read %s: %w", metric, err)
	}
	for _, ts := range timeseries {
		series++
		samples += int64(len(ts.Samples))
		for _, sample := range ts.Samples {
			if sample.Timestamp > newestMs {
				newestMs = sample.Timestamp
			}
		}
	}
	return samples, series, newestMs, nil
}
