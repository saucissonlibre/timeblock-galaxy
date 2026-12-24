package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

type queryDef struct {
	id   string
	name string
	expr string
}

var queries = []queryDef{
	{"Q1", "selective single-host rate", `rate(node_cpu_seconds_total{instance="host-00042",mode="idle"}[5m])`},
	{"Q2", "regex single-host family", `avg_over_time(node_memory_MemAvailable_bytes{instance=~"host-0004[0-9]"}[15m])`},
	{"Q3", "fleet CPU utilization", `1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))`},
	{"Q4", "fleet memory pressure", `1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)`},
	{"Q5", "target down filter", `up == 0`},
}

// promClient talks to tmb-server's `/api/v1/query` and `/api/v1/query_range`.
type promClient struct {
	base   string
	client *http.Client
}

func (c *promClient) promQuery(ctx context.Context, expr string, atMs int64) ([]byte, error) {
	q := url.Values{}
	q.Set("query", expr)
	q.Set("time", strconv.FormatFloat(float64(atMs)/1000.0, 'f', 3, 64))
	return c.get(ctx, c.base+"/api/v1/query?"+q.Encode())
}

func (c *promClient) promQueryRange(ctx context.Context, expr string, startMs, endMs, stepMs int64) ([]byte, error) {
	q := url.Values{}
	q.Set("query", expr)
	q.Set("start", strconv.FormatFloat(float64(startMs)/1000.0, 'f', 3, 64))
	q.Set("end", strconv.FormatFloat(float64(endMs)/1000.0, 'f', 3, 64))
	q.Set("step", strconv.FormatFloat(float64(stepMs)/1000.0, 'f', 3, 64))
	return c.get(ctx, c.base+"/api/v1/query_range?"+q.Encode())
}

func (c *promClient) get(ctx context.Context, u string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return raw, fmt.Errorf("HTTP %d: %s", resp.StatusCode, raw)
	}
	return raw, nil
}

// ---- response parsing / parity -------------------------------------------------------------

type promSample struct {
	ts  float64
	val float64
}

type promSeries struct {
	labels  map[string]string
	key     string // full label set, including __name__
	keyBase string // label set without __name__, for cross-engine identity
	samples []promSample
}

type promEnvelope struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string   `json:"metric"`
			Value  []json.RawMessage   `json:"value"`
			Values [][]json.RawMessage `json:"values"`
		} `json:"result"`
	} `json:"data"`
	Error string `json:"error"`
}

func parsePromResponse(raw []byte) ([]promSeries, error) {
	var env promEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("decode Prometheus JSON: %w: %.200s", err, raw)
	}
	if env.Status != "success" {
		return nil, fmt.Errorf("Prometheus error response (%s): %.200s", env.Status, env.Error)
	}
	out := make([]promSeries, 0, len(env.Data.Result))
	for _, r := range env.Data.Result {
		s := promSeries{labels: r.Metric, key: labelKey(r.Metric), keyBase: labelKeyWithoutName(r.Metric)}
		if len(r.Value) > 0 {
			ts, val, err := parsePair(r.Value)
			if err != nil {
				return nil, err
			}
			s.samples = append(s.samples, promSample{ts, val})
		}
		for _, pair := range r.Values {
			ts, val, err := parsePair(pair)
			if err != nil {
				return nil, err
			}
			s.samples = append(s.samples, promSample{ts, val})
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].key < out[j].key })
	return out, nil
}

func parsePair(pair []json.RawMessage) (float64, float64, error) {
	if len(pair) != 2 {
		return 0, 0, fmt.Errorf("bad sample pair: %d elements", len(pair))
	}
	var ts float64
	if err := json.Unmarshal(pair[0], &ts); err != nil {
		return 0, 0, fmt.Errorf("sample timestamp: %w", err)
	}
	var valStr string
	if err := json.Unmarshal(pair[1], &valStr); err == nil {
		v, err := strconv.ParseFloat(valStr, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("sample value %q: %w", valStr, err)
		}
		return ts, v, nil
	}
	var v float64
	if err := json.Unmarshal(pair[1], &v); err != nil {
		return 0, 0, fmt.Errorf("sample value: %w", err)
	}
	return ts, v, nil
}

func labelKey(labels map[string]string) string {
	return labelKeyExcept(labels, "")
}

func labelKeyWithoutName(labels map[string]string) string {
	return labelKeyExcept(labels, "__name__")
}

func labelKeyExcept(labels map[string]string, skip string) string {
	names := make([]string, 0, len(labels))
	for k := range labels {
		if k == skip {
			continue
		}
		names = append(names, k)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, k := range names {
		b.WriteString(k)
		b.WriteByte(0)
		b.WriteString(labels[k])
		b.WriteByte(1)
	}
	return b.String()
}

type parityResult struct {
	tmbSeries      int
	greptimeSeries int
	tmbPoints      int
	greptimePoints int
	maxAbsDiff     float64
	nameDiffs      int // series where one engine kept __name__ and the other dropped it
	ok             bool
	detail         string
}

func compareResults(tmbRaw, greptimeRaw []byte) (parityResult, error) {
	var out parityResult
	a, err := parsePromResponse(tmbRaw)
	if err != nil {
		return out, fmt.Errorf("tmb response: %w", err)
	}
	b, err := parsePromResponse(greptimeRaw)
	if err != nil {
		return out, fmt.Errorf("greptime response: %w", err)
	}
	out.tmbSeries, out.greptimeSeries = len(a), len(b)
	for _, s := range a {
		out.tmbPoints += len(s.samples)
	}
	for _, s := range b {
		out.greptimePoints += len(s.samples)
	}
	if len(a) != len(b) {
		out.detail = fmt.Sprintf("series count %d != %d", len(a), len(b))
		return out, nil
	}
	// Series are identified by every label except __name__: GreptimeDB v1.4.0-beta.1 retains
	// __name__ on range functions (rate, avg_over_time) where Prometheus and tmb-promql drop it.
	byKey := make(map[string]promSeries, len(b))
	for _, s := range b {
		if _, dup := byKey[s.keyBase]; dup {
			out.detail = fmt.Sprintf("GreptimeDB returned duplicate label sets without __name__: %s", describeLabels(s.labels))
			return out, nil
		}
		byKey[s.keyBase] = s
	}
	seen := make(map[string]bool, len(a))
	for _, sa := range a {
		if seen[sa.keyBase] {
			out.detail = fmt.Sprintf("tmb returned duplicate label sets without __name__: %s", describeLabels(sa.labels))
			return out, nil
		}
		seen[sa.keyBase] = true
		sb, ok := byKey[sa.keyBase]
		if !ok {
			out.detail = fmt.Sprintf("tmb series not in GreptimeDB: %s (tmb=%d greptime=%d)", describeLabels(sa.labels), len(a), len(b))
			return out, nil
		}
		if sa.labels["__name__"] != sb.labels["__name__"] {
			out.nameDiffs++
		}
		if len(sa.samples) != len(sb.samples) {
			out.detail = fmt.Sprintf("series %s: points %d != %d", describeLabels(sa.labels), len(sa.samples), len(sb.samples))
			return out, nil
		}
		for i := range sa.samples {
			pa, pb := sa.samples[i], sb.samples[i]
			if diff := pa.ts - pb.ts; diff > 1e-3 || diff < -1e-3 {
				out.detail = fmt.Sprintf("series %s point %d timestamp %.3f != %.3f", describeLabels(sa.labels), i, pa.ts, pb.ts)
				return out, nil
			}
			d := pa.val - pb.val
			if d < 0 {
				d = -d
			}
			if d > out.maxAbsDiff {
				out.maxAbsDiff = d
			}
			tol := 1e-6 + 1e-6*max64(abs64(pa.val), abs64(pb.val))
			if d > tol {
				out.detail = fmt.Sprintf("series %s point %d value %g != %g (diff %g)", describeLabels(sa.labels), i, pa.val, pb.val, d)
				return out, nil
			}
		}
	}
	out.ok = true
	return out, nil
}

func describeLabels(labels map[string]string) string {
	names := make([]string, 0, len(labels))
	for k := range labels {
		names = append(names, k)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, k := range names {
		parts = append(parts, fmt.Sprintf("%s=%q", k, labels[k]))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func abs64(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

func max64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
