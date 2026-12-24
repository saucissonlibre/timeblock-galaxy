package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"

	"github.com/prometheus/prometheus/model/labels"
)

// FixtureConfig mirrors the upstream BenchmarkSelect fixture dimensions exactly.
// Suite A (upstream verbatim): 5 × 100 × 5 × 10 × 20 × 3 = 1,500,000 series × 1 sample.
// Suite B (multi-sample supplement): same label structure, 150,000 series × 60 samples.
type FixtureConfig struct {
	Metrics          int
	Instances        int
	Regions          int
	Zones            int
	Services         int
	Environments     int
	SamplesPerSeries int
	StepMs           int64
}

func (c FixtureConfig) SeriesCount() int {
	return c.Metrics * c.Instances * c.Regions * c.Zones * c.Services * c.Environments
}

// SeriesIndex loops m, i, r, z, s, e in the same (lexicographic) order as the upstream
// BenchmarkSelect append loops and returns the flat series id.
func (c FixtureConfig) SeriesIndex(m, i, r, z, s, e int) int {
	return (((((m*c.Instances+i)*c.Regions+r)*c.Zones+z)*c.Services+s)*c.Environments + e)
}

// ForEachSeries iterates every series in fixture order.
func (c FixtureConfig) ForEachSeries(fn func(sid int, lbls labels.Labels)) {
	for m := 0; m < c.Metrics; m++ {
		for i := 0; i < c.Instances; i++ {
			for r := 0; r < c.Regions; r++ {
				for z := 0; z < c.Zones; z++ {
					for s := 0; s < c.Services; s++ {
						for e := 0; e < c.Environments; e++ {
							fn(c.SeriesIndex(m, i, r, z, s, e), SeriesLabels(m, i, r, z, s, e))
						}
					}
				}
			}
		}
	}
}

func SeriesLabels(m, i, r, z, s, e int) labels.Labels {
	return labels.FromStrings(
		"__name__", MetricName(m),
		"instance", fmt.Sprintf("instance-%d", i),
		"region", fmt.Sprintf("region-%d", r),
		"zone", fmt.Sprintf("zone-%d", z),
		"service", fmt.Sprintf("service-%d", s),
		"environment", fmt.Sprintf("environment-%d", e),
	)
}

func MetricName(m int) string { return fmt.Sprintf("test_metric_%d", m) }

// splitmix64 finalizer, identical in the Go harness and the Rust runner.
func splitmix64(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

// BaseValue is the smooth time-series base: exact dyadic float, bit-identical in Go and Rust.
func BaseValue(sid int) float64 {
	z := splitmix64(uint64(sid) + 42)
	return float64(z&0xFFFF) / 64.0
}

// SampleValue returns the exact IEEE-754 value of series sid at sample t.
// All terms are dyadic fractions (k/1024, t*0.25, k/64), so the sum is exact in IEEE-754
// and bit-identical across Go and Rust.
func SampleValue(sid, t int) float64 {
	z := splitmix64(uint64(sid)*1_000_003 + uint64(t) + 42)
	return BaseValue(sid) + float64(t)*0.25 + float64(z&0x3FF)/1024.0
}

// CanonicalLabels renders labels as `{name=value,...}` sorted by name — the exact same
// string the Rust runner builds from the .tmb columns.
func CanonicalLabels(names, values []string) string {
	idx := make([]int, len(names))
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(a, b int) bool { return names[idx[a]] < names[idx[b]] })
	out := "{"
	for n, i := range idx {
		if n > 0 {
			out += ","
		}
		out += names[i] + "=" + values[i]
	}
	return out + "}"
}

// CanonicalFromLabels is CanonicalLabels for a Prometheus labels.Labels (already name-sorted).
func CanonicalFromLabels(lbls labels.Labels) string {
	out := "{"
	first := true
	lbls.Range(func(l labels.Label) {
		if !first {
			out += ","
		}
		first = false
		out += l.Name + "=" + l.Value
	})
	return out + "}"
}

// Digest is the order-independent per-query verification digest over every returned
// `(canonical_labels, ts_ms, val_bits)`: a wrapping 128-bit sum and XOR of the first 16
// SHA-256 bytes of each sample record.
type Digest struct {
	SeriesCount uint64
	SampleCount uint64
	SumHash     [2]uint64
	XorHash     [2]uint64
}

func (d *Digest) Reset() { *d = Digest{} }

// Series records one returned series.
func (d *Digest) Series() { d.SeriesCount++ }

// Sample hashes one returned sample record.
func (d *Digest) Sample(canonical string, tsMs int64, valBits uint64) {
	d.SampleCount++
	var buf []byte
	buf = append(buf, canonical...)
	buf = append(buf, '|')
	buf = strconv.AppendInt(buf, tsMs, 10)
	buf = append(buf, '|')
	buf = strconv.AppendUint(buf, valBits, 16)
	sum := sha256.Sum256(buf)
	a := binary.LittleEndian.Uint64(sum[:8])
	b := binary.LittleEndian.Uint64(sum[8:16])
	d.SumHash[0] += a
	d.SumHash[1] += b
	d.XorHash[0] ^= a
	d.XorHash[1] ^= b
}
