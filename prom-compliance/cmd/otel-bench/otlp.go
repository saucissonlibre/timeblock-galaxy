package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"
)

// Minimal protobuf wire encoder for the OTLP `ExportMetricsServiceRequest` messages. The shape
// matches `go.opentelemetry.io/proto/otlp` field numbers (checked against metrics.pb.go /
// common.pb.go), but keeping it inline means CGO_ENABLED=0 builds need no extra module.

type pbuf struct{ b []byte }

func (p *pbuf) varint(v uint64) {
	for v >= 0x80 {
		p.b = append(p.b, byte(v)|0x80)
		v >>= 7
	}
	p.b = append(p.b, byte(v))
}

func (p *pbuf) key(field, wire int) { p.varint(uint64(field<<3 | wire)) }

func (p *pbuf) str(field int, s string) {
	p.key(field, 2)
	p.varint(uint64(len(s)))
	p.b = append(p.b, s...)
}

func (p *pbuf) bytes(field int, payload []byte) {
	p.key(field, 2)
	p.varint(uint64(len(payload)))
	p.b = append(p.b, payload...)
}

func (p *pbuf) msg(field int, fn func(*pbuf)) {
	var inner pbuf
	fn(&inner)
	p.bytes(field, inner.b)
}

func (p *pbuf) boolField(field int, v bool) {
	p.key(field, 0)
	if v {
		p.b = append(p.b, 1)
	} else {
		p.b = append(p.b, 0)
	}
}

func (p *pbuf) varintField(field int, v uint64) {
	p.key(field, 0)
	p.varint(v)
}

func (p *pbuf) zigzag32(field int, v int32) {
	p.key(field, 0)
	zz := int64(v)
	p.varint(uint64((zz << 1) ^ (zz >> 63)))
}

func (p *pbuf) fixed64Field(field int, v uint64) {
	p.key(field, 1)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	p.b = append(p.b, buf[:]...)
}

func (p *pbuf) doubleField(field int, v float64) { p.fixed64Field(field, math.Float64bits(v)) }

func (p *pbuf) sfixed64Field(field int, v int64) { p.fixed64Field(field, uint64(v)) }

func (p *pbuf) packedFixed64(field int, vals []uint64) {
	if len(vals) == 0 {
		return
	}
	payload := make([]byte, 0, len(vals)*8)
	var buf [8]byte
	for _, v := range vals {
		binary.LittleEndian.PutUint64(buf[:], v)
		payload = append(payload, buf[:]...)
	}
	p.bytes(field, payload)
}

func (p *pbuf) packedDoubles(field int, vals []float64) {
	if len(vals) == 0 {
		return
	}
	bits := make([]uint64, len(vals))
	for i, v := range vals {
		bits[i] = math.Float64bits(v)
	}
	p.packedFixed64(field, bits)
}

func (p *pbuf) packedVarints(field int, vals []uint64) {
	if len(vals) == 0 {
		return
	}
	var inner pbuf
	for _, v := range vals {
		inner.varint(v)
	}
	p.bytes(field, inner.b)
}

func anyString(s string) []byte {
	var p pbuf
	p.str(1, s)
	return p.b
}

func anyInt(v int64) []byte {
	var p pbuf
	p.varintField(3, uint64(v))
	return p.b
}

func anyDouble(v float64) []byte {
	var p pbuf
	p.doubleField(4, v)
	return p.b
}

func kvString(key, val string) []byte {
	var p pbuf
	p.str(1, key)
	p.bytes(2, anyString(val))
	return p.b
}

func resourceMessage(attrs [][2]string) []byte {
	var p pbuf
	for _, a := range attrs {
		p.bytes(1, kvString(a[0], a[1]))
	}
	return p.b
}

func scopeMessage(name, version string, attrs [][2]string) []byte {
	var p pbuf
	p.str(1, name)
	p.str(2, version)
	for _, a := range attrs {
		p.bytes(3, kvString(a[0], a[1]))
	}
	return p.b
}

func numberDP(attrs [][2]string, startNS, timeNS uint64, value float64) []byte {
	var p pbuf
	for _, a := range attrs {
		p.bytes(7, kvString(a[0], a[1]))
	}
	p.fixed64Field(2, startNS)
	p.fixed64Field(3, timeNS)
	p.doubleField(4, value)
	return p.b
}

func numberDPInt(attrs [][2]string, startNS, timeNS uint64, value int64) []byte {
	var p pbuf
	for _, a := range attrs {
		p.bytes(7, kvString(a[0], a[1]))
	}
	p.fixed64Field(2, startNS)
	p.fixed64Field(3, timeNS)
	p.sfixed64Field(6, value)
	return p.b
}

func histogramDP(attrs [][2]string, startNS, timeNS, count uint64, sum float64, hasSum bool, minV, maxV float64, hasMinMax bool, bounds []float64, counts []uint64) []byte {
	var p pbuf
	for _, a := range attrs {
		p.bytes(9, kvString(a[0], a[1]))
	}
	p.fixed64Field(2, startNS)
	p.fixed64Field(3, timeNS)
	p.fixed64Field(4, count)
	if hasSum {
		p.doubleField(5, sum)
	}
	p.packedFixed64(6, counts)
	p.packedDoubles(7, bounds)
	if hasMinMax {
		p.doubleField(11, minV)
		p.doubleField(12, maxV)
	}
	return p.b
}

func bucketsMessage(offset int32, counts []uint64) []byte {
	var p pbuf
	p.zigzag32(1, offset)
	p.packedVarints(2, counts)
	return p.b
}

func expHistogramDP(attrs [][2]string, startNS, timeNS, count uint64, sum float64, hasSum bool, scale int32, zeroCount uint64, zeroThreshold float64, posOffset int32, posCounts []uint64, negOffset int32, negCounts []uint64, minV, maxV float64, hasMinMax bool) []byte {
	var p pbuf
	for _, a := range attrs {
		p.bytes(1, kvString(a[0], a[1]))
	}
	p.fixed64Field(2, startNS)
	p.fixed64Field(3, timeNS)
	p.fixed64Field(4, count)
	if hasSum {
		p.doubleField(5, sum)
	}
	p.zigzag32(6, scale)
	p.fixed64Field(7, zeroCount)
	if len(posCounts) > 0 {
		p.bytes(8, bucketsMessage(posOffset, posCounts))
	}
	if len(negCounts) > 0 {
		p.bytes(9, bucketsMessage(negOffset, negCounts))
	}
	if hasMinMax {
		p.doubleField(12, minV)
		p.doubleField(13, maxV)
	}
	p.doubleField(14, zeroThreshold)
	return p.b
}

func metricGauge(name, unit string, dps [][]byte) []byte {
	var p pbuf
	p.str(1, name)
	p.str(3, unit)
	p.msg(5, func(g *pbuf) {
		for _, dp := range dps {
			g.bytes(1, dp)
		}
	})
	return p.b
}

func metricSum(name, unit string, temporality int, monotonic bool, dps [][]byte) []byte {
	var p pbuf
	p.str(1, name)
	p.str(3, unit)
	p.msg(7, func(s *pbuf) {
		for _, dp := range dps {
			s.bytes(1, dp)
		}
		s.varintField(2, uint64(temporality))
		s.boolField(3, monotonic)
	})
	return p.b
}

func metricHistogram(name, unit string, temporality int, dps [][]byte) []byte {
	var p pbuf
	p.str(1, name)
	p.str(3, unit)
	p.msg(9, func(h *pbuf) {
		for _, dp := range dps {
			h.bytes(1, dp)
		}
		h.varintField(2, uint64(temporality))
	})
	return p.b
}

func metricExpHistogram(name, unit string, temporality int, dps [][]byte) []byte {
	var p pbuf
	p.str(1, name)
	p.str(3, unit)
	p.msg(10, func(h *pbuf) {
		for _, dp := range dps {
			h.bytes(1, dp)
		}
		h.varintField(2, uint64(temporality))
	})
	return p.b
}

func scopeMetrics(scope []byte, metrics [][]byte) []byte {
	var p pbuf
	p.bytes(1, scope)
	for _, m := range metrics {
		p.bytes(2, m)
	}
	return p.b
}

func resourceMetrics(resource []byte, scopes [][]byte) []byte {
	var p pbuf
	p.bytes(1, resource)
	for _, s := range scopes {
		p.bytes(2, s)
	}
	return p.b
}

func exportRequest(resourceMetrics [][]byte) []byte {
	var p pbuf
	for _, rm := range resourceMetrics {
		p.bytes(1, rm)
	}
	return p.b
}

func gzipBytes(raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func postOTLP(ctx context.Context, client *http.Client, baseURL string, body []byte, gzipped bool) (int, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/metrics", bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	if gzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, resp.Header, fmt.Errorf("POST /v1/metrics: %s after %s: %s", resp.Status, time.Since(start), out)
	}
	return resp.StatusCode, resp.Header, nil
}
