package main

import (
	"fmt"
	"math"
)

const (
	metricsPerPod   = 6
	samplesFloat    = 120
	samplesExplicit = 60
	samplesExp      = 80
	datapointsPod   = 4*samplesFloat + samplesExplicit + samplesExp // 620

	metricGaugeCPU     = "otel_k8s_pod_cpu_utilization"
	metricGaugeMem     = "otel_k8s_pod_memory_working_set_bytes"
	metricSumRequests  = "otel_http_server_requests_total"
	metricSumQueue     = "otel_queue_dispatched_total"
	metricExplicitHist = "otel_http_server_duration_milliseconds"
	metricExpHist      = "otel_rpc_server_duration_milliseconds"
	metricRW2Hist      = "otel_rw2_native_duration_milliseconds"
	metricGzipProbe    = "otel_gzip_probe_gauge"

	metricCanaryGauge = "otel_crash_canary_gauge"
	metricCanarySum   = "otel_crash_canary_sum"
	metricCanaryHist  = "otel_crash_canary_hist_ms"
	metricCanaryExp   = "otel_crash_canary_exp_ms"
)

var (
	explicitBounds  = []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000}
	explicitWeights = []uint64{1, 2, 4, 8, 12, 16, 10, 6, 4, 2, 1, 1, 0}
	expWeights      = []uint64{1, 1, 2, 3, 4, 5, 7, 9, 8, 7, 5, 4, 2, 1}
	httpRoutes      = []string{"/api/v1/infer", "/api/v1/health", "/api/v1/chat", "/metrics"}
	rpcRoutes       = []string{"/rpc.Inference/Run", "/rpc.Inference/Stream", "/rpc.Health/Check"}
)

const (
	expScale  = 3
	expOffset = 48
	expBucket = 14
	interval  = int64(15_000_000_000)
)

type dataset struct {
	series          int
	pods            int
	datapoints      int64
	endNS           int64
	payloads        [][]byte // one serialized ResourceMetrics per pod
	seriesPerMetric map[string]int
}

func tsFor(endNS int64, count, j int) uint64 {
	return uint64(endNS - int64(count-1-j)*interval)
}

func podResourceAttrs(p int) [][2]string {
	return [][2]string{
		{"cluster", fmt.Sprintf("cluster-%d", p%5)},
		{"namespace", fmt.Sprintf("namespace-%02d", p%20)},
		{"service", fmt.Sprintf("service-%02d", p%50)},
		{"pod", fmt.Sprintf("pod-%05d", p)},
		{"node", fmt.Sprintf("node-%03d", p%200)},
	}
}

func cpuValue(p, j int) float64 {
	return 0.35 + 0.25*math.Sin(float64(p%37)/7.0+float64(j)/11.0) + float64(p%5)*0.01
}

func memValue(p, j int) float64 {
	return float64(512<<20) + float64((p%64)<<20) + float64(j)*1e6 + float64((p*13+j*7)%17)*1e5
}

func requestsValue(p, j int) float64 {
	return float64(1000+p%100) + float64(j)*(50+float64(p%40))
}

func queueDeltaValue(p, j int) float64 {
	return float64(20 + (p*7+j*3)%15)
}

func bucketMid(i int) float64 {
	if i == 0 {
		return explicitBounds[0] / 2
	}
	if i == len(explicitBounds) {
		return explicitBounds[len(explicitBounds)-1] * 1.2
	}
	return (explicitBounds[i-1] + explicitBounds[i]) / 2
}

func expBucketValue(index int32) float64 {
	// OTel bucket index k covers (base^k, base^(k+1)] with base = 2^(2^-scale).
	return math.Exp2((float64(index) + 0.5) * math.Exp2(-float64(expScale)))
}

func buildPodPayload(p int, endNS int64) []byte {
	route := httpRoutes[p%len(httpRoutes)]
	method := "GET"
	if p%2 == 0 {
		method = "POST"
	}
	status := "200"
	if p%17 == 0 {
		status = "500"
	}
	dpHTTP := [][2]string{{"route", route}, {"method", method}, {"status_code", status}}
	dpRPC := [][2]string{{"route", rpcRoutes[p%len(rpcRoutes)]}, {"method", "POST"}, {"status_code", status}}
	queue := "ingest"
	if p%2 == 1 {
		queue = "export"
	}
	dpQueue := [][2]string{{"queue", queue}, {"priority", "high"}}
	var dpCPU, dpMem [][2]string
	if p%8 == 0 {
		dpCPU = [][2]string{{"canary", "true"}}
	}
	if p%13 == 0 {
		dpMem = [][2]string{{"debug_mode", "on"}}
	}

	// Gauges and sums.
	gaugeCPU := make([][]byte, 0, samplesFloat)
	gaugeMem := make([][]byte, 0, samplesFloat)
	sumReq := make([][]byte, 0, samplesFloat)
	sumQueue := make([][]byte, 0, samplesFloat)
	for j := 0; j < samplesFloat; j++ {
		ts := tsFor(endNS, samplesFloat, j)
		start := tsFor(endNS, samplesFloat, 0)
		gaugeCPU = append(gaugeCPU, numberDP(dpCPU, start, ts, cpuValue(p, j)))
		gaugeMem = append(gaugeMem, numberDP(dpMem, start, ts, memValue(p, j)))
		sumReq = append(sumReq, numberDP(dpHTTP, start, ts, requestsValue(p, j)))
		sumQueue = append(sumQueue, numberDP(dpQueue, ts-uint64(interval), ts, queueDeltaValue(p, j)))
	}

	// Explicit-bucket cumulative histogram.
	counts := make([]uint64, len(explicitBounds)+1)
	var histCount uint64
	var histSum float64
	histDPs := make([][]byte, 0, samplesExplicit)
	for j := 0; j < samplesExplicit; j++ {
		for b := range counts {
			inc := explicitWeights[b] + uint64((p*3+j*5+b*7)%5)
			if b == len(explicitBounds) {
				inc = uint64((p + j) % 2)
			}
			counts[b] += inc
			histCount += inc
			histSum += float64(inc) * bucketMid(b)
		}
		ts := tsFor(endNS, samplesExplicit, j)
		snapshot := append([]uint64(nil), counts...)
		histDPs = append(histDPs, histogramDP(dpHTTP, tsFor(endNS, samplesExplicit, 0), ts,
			histCount, histSum, true, 0.5+float64(p%5)*0.1, 45000+float64(p%100), true, explicitBounds, snapshot))
	}

	// Exponential cumulative histogram: scale 3, 14 dense positive buckets around ~60-200ms.
	expCounts := make([]uint64, expBucket)
	var expCount, expZero uint64
	var expSum float64
	expDPs := make([][]byte, 0, samplesExp)
	for j := 0; j < samplesExp; j++ {
		if (p+j)%4 == 0 {
			expZero++
			expCount++
		}
		for b := 0; b < expBucket; b++ {
			inc := expWeights[b] + uint64((p*5+j*3+b*4)%4)
			expCounts[b] += inc
			expCount += inc
			expSum += float64(inc) * expBucketValue(expOffset+int32(b))
		}
		ts := tsFor(endNS, samplesExp, j)
		snapshot := append([]uint64(nil), expCounts...)
		expDPs = append(expDPs, expHistogramDP(dpRPC, tsFor(endNS, samplesExp, 0), ts,
			expCount, expSum, true, expScale, expZero, 0.001, expOffset, snapshot, 0, nil, 0, 0, false))
	}

	runtimeMetrics := [][]byte{
		metricGauge(metricGaugeCPU, "1", gaugeCPU),
		metricGauge(metricGaugeMem, "By", gaugeMem),
		metricSum(metricSumQueue, "1", 1, true, sumQueue), // Delta temporality
	}
	httpMetrics := [][]byte{
		metricSum(metricSumRequests, "1", 2, true, sumReq), // Cumulative temporality
		metricHistogram(metricExplicitHist, "ms", 2, histDPs),
	}
	rpcMetrics := [][]byte{
		metricExpHistogram(metricExpHist, "ms", 2, expDPs),
	}
	resource := resourceMessage(podResourceAttrs(p))
	scopes := [][]byte{
		scopeMetrics(scopeMessage("tmb.runtime", "1.4.2", [][2]string{{"sdk_language", "go"}, {"agent", "tmb-otel-bench"}}), runtimeMetrics),
		scopeMetrics(scopeMessage("tmb.http", "2.0.1", [][2]string{{"sdk_language", "go"}, {"protocol", "http"}}), httpMetrics),
		scopeMetrics(scopeMessage("tmb.rpc", "3.1.0", [][2]string{{"sdk_language", "go"}, {"protocol", "grpc"}}), rpcMetrics),
	}
	return resourceMetrics(resource, scopes)
}

func buildDataset(series int, endNS int64) (*dataset, error) {
	if series < metricsPerPod {
		return nil, fmt.Errorf("--series must be at least %d", metricsPerPod)
	}
	pods := series / metricsPerPod
	d := &dataset{
		series:     pods * metricsPerPod,
		pods:       pods,
		datapoints: int64(pods) * datapointsPod,
		endNS:      endNS,
		payloads:   make([][]byte, pods),
		seriesPerMetric: map[string]int{
			metricGaugeCPU:     pods,
			metricGaugeMem:     pods,
			metricSumRequests:  pods,
			metricSumQueue:     pods,
			metricExplicitHist: pods,
			metricExpHist:      pods,
		},
	}
	for p := 0; p < pods; p++ {
		d.payloads[p] = buildPodPayload(p, endNS)
	}
	return d, nil
}

// canaryPayload carries one datapoint of each of the 4 OTel metric types for a distinct pod; pushed
// just before SIGKILL without a flush, so WAL replay must recover every type.
func canaryPayload(tsNS uint64) []byte {
	resource := resourceMessage([][2]string{
		{"cluster", "cluster-0"}, {"namespace", "namespace-canary"},
		{"service", "service-canary"}, {"pod", "pod-crash"}, {"node", "node-000"},
	})
	scope := scopeMessage("tmb.canary", "0.1.0", [][2]string{{"sdk_language", "go"}})
	metrics := [][]byte{
		metricGauge(metricCanaryGauge, "1", [][]byte{numberDP(nil, tsNS, tsNS, 77.5)}),
		metricSum(metricCanarySum, "1", 2, true, [][]byte{numberDPInt(nil, tsNS, tsNS, 123)}),
		metricHistogram(metricCanaryHist, "ms", 2, [][]byte{
			histogramDP(nil, tsNS, tsNS, 3, 7.5, true, 0.5, 9, true, []float64{1, 5}, []uint64{1, 1, 1}),
		}),
		metricExpHistogram(metricCanaryExp, "ms", 2, [][]byte{
			expHistogramDP(nil, tsNS, tsNS, 20, 50, true, 0, 0, 0.001, 0, []uint64{10, 10}, 0, nil, 0, 0, false),
		}),
	}
	return resourceMetrics(resource, [][]byte{scopeMetrics(scope, metrics)})
}

// gzipProbePayload is a small 3-datapoint gauge pushed with `Content-Encoding: gzip`.
func gzipProbePayload(endNS int64) []byte {
	resource := resourceMessage([][2]string{
		{"cluster", "cluster-0"}, {"namespace", "namespace-gzip"},
		{"service", "service-gzip"}, {"pod", "pod-gzip"}, {"node", "node-000"},
	})
	scope := scopeMessage("tmb.probe", "0.1.0", [][2]string{{"sdk_language", "go"}})
	values := []float64{7, 8, 9}
	dps := make([][]byte, 0, len(values))
	for i, v := range values {
		ts := uint64(endNS - int64(len(values)-1-i)*interval)
		dps = append(dps, numberDP([][2]string{{"route", "/gz"}}, uint64(endNS-2*interval), ts, v))
	}
	return resourceMetrics(resource, [][]byte{
		scopeMetrics(scope, [][]byte{metricGauge(metricGzipProbe, "1", dps)}),
	})
}
