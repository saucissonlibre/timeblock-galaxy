package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"prom-compliance/prombench"
)

type apiPoint struct {
	metric map[string]string
	value  float64
}

type apiResult struct {
	points []apiPoint
}

func (r apiResult) Series() int { return len(r.points) }

func (r apiResult) ValueFor(pod string) (float64, bool) {
	for _, p := range r.points {
		if p.metric["pod"] == pod {
			return p.value, true
		}
	}
	return 0, false
}

func (r apiResult) AllFinitePositive() bool {
	if len(r.points) == 0 {
		return false
	}
	for _, p := range r.points {
		if math.IsNaN(p.value) || math.IsInf(p.value, 0) || p.value <= 0 {
			return false
		}
	}
	return true
}

func (r apiResult) First() (float64, bool) {
	if len(r.points) == 0 {
		return 0, false
	}
	return r.points[0].value, true
}

func parsePromValue(s string) (float64, error) {
	switch s {
	case "NaN":
		return math.NaN(), nil
	case "+Inf":
		return math.Inf(1), nil
	case "-Inf":
		return math.Inf(-1), nil
	default:
		return strconv.ParseFloat(s, 64)
	}
}

// promQuery runs one Prometheus-compatible instant query against tmb-server's `/api/v1/query`.
func promQuery(ctx context.Context, client *http.Client, baseURL, expr, timeSec string) (apiResult, float64, error) {
	var out apiResult
	u := baseURL + "/api/v1/query?query=" + url.QueryEscape(expr) + "&time=" + url.QueryEscape(timeSec)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return out, 0, err
	}
	start := time.Now()
	resp, err := client.Do(req)
	wallMs := float64(time.Since(start).Microseconds()) / 1000
	if err != nil {
		return out, wallMs, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return out, wallMs, err
	}
	if resp.StatusCode != http.StatusOK {
		return out, wallMs, fmt.Errorf("GET /api/v1/query %q: %s: %s", expr, resp.Status, body)
	}
	var parsed struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return out, wallMs, fmt.Errorf("parse query %q: %w", expr, err)
	}
	if parsed.Status != "success" {
		return out, wallMs, fmt.Errorf("query %q failed: %s", expr, parsed.Error)
	}
	for _, r := range parsed.Data.Result {
		valStr := ""
		if len(r.Value) >= 2 {
			_ = json.Unmarshal(r.Value[1], &valStr)
		}
		v, err := parsePromValue(valStr)
		if err != nil {
			return out, wallMs, fmt.Errorf("query %q value %q: %w", expr, valStr, err)
		}
		out.points = append(out.points, apiPoint{metric: r.Metric, value: v})
	}
	return out, wallMs, nil
}

// queryWithTrace runs one PromQL query with server-side S3 accounting from `GET /-/queries`.
func queryWithTrace(ctx context.Context, server *prombench.Tmb, client *http.Client, expr, timeSec string) (xrayRow, apiResult, error) {
	var row xrayRow
	if err := server.ResetQueries(ctx); err != nil {
		return row, apiResult{}, err
	}
	res, wallMs, err := promQuery(ctx, client, server.URL(), expr, timeSec)
	if err != nil {
		return row, res, err
	}
	qlog, err := server.Queries(ctx)
	if err != nil {
		return row, res, err
	}
	var trace prombench.QueryTrace
	if len(qlog.Recent) > 0 {
		trace = qlog.Recent[len(qlog.Recent)-1]
	}
	row = xrayRow{
		expr:     expr,
		wallMs:   wallMs,
		serverMs: trace.TotalMs,
		gets:     trace.S3Gets,
		bytes:    trace.S3Bytes,
		blocks:   trace.BlocksScanned,
		series:   int64(res.Series()),
		samples:  trace.SamplesReturned,
	}
	return row, res, nil
}

func medianXray(rows []xrayRow) xrayRow {
	if len(rows) == 0 {
		return xrayRow{}
	}
	copied := append([]xrayRow(nil), rows...)
	med := func(less func(a, b xrayRow) bool) xrayRow {
		for i := 0; i < len(copied); i++ {
			for j := i + 1; j < len(copied); j++ {
				if less(copied[j], copied[i]) {
					copied[i], copied[j] = copied[j], copied[i]
				}
			}
		}
		return copied[len(copied)/2]
	}
	out := med(func(a, b xrayRow) bool { return a.wallMs < b.wallMs })
	out.serverMs = med(func(a, b xrayRow) bool { return a.serverMs < b.serverMs }).serverMs
	out.gets = med(func(a, b xrayRow) bool { return a.gets < b.gets }).gets
	out.bytes = med(func(a, b xrayRow) bool { return a.bytes < b.bytes }).bytes
	return out
}
