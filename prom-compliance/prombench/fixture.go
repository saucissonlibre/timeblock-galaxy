package prombench

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/compliance"
	"github.com/prometheus/prometheus/prompb"
)

// Fixture is one recorded scrape replay: the exposition bodies a target was served, and the exact
// series each acknowledged scrape handed the store. Replaying the recorded series (not re-scraping)
// is what makes a comparison independent of wall clock: the retained 1-hour head window of the
// reference would otherwise silently drop more of a stale fixture on every later run.
type Fixture struct {
	Dir      string
	Payloads []compliance.ScrapePayload
	// Pushed is what the scrapes below put into the store, one entry per scrape, in order.
	Pushed [][]prompb.TimeSeries
	// EndMs is the newest replayed sample: the suite's evaluation `end`.
	EndMs int64
}

// FixtureMeta is `meta.json` of a recorded fixture.
type FixtureMeta struct {
	EndMs      int64  `json:"end_ms"`
	IntervalMs int64  `json:"interval_ms"`
	Job        string `json:"job"`
	Payloads   int    `json:"payloads"`
	Pushed     int    `json:"pushed_series"`
}

// RecordedSeries is one series of `pushed.jsonl`: labels and `(ms, IEEE-754 bits)` samples, so a
// replay stores exactly the bits the scrape delivered.
type RecordedSeries struct {
	Labels  [][2]string      `json:"labels"`
	Samples []RecordedSample `json:"samples"`
}

// RecordedSample is one recorded sample: its millisecond timestamp and float bits.
type RecordedSample struct {
	TS   int64  `json:"ts"`
	Bits string `json:"bits"`
}

// RecordSeries is the JSON form of one pushed scrape.
func RecordSeries(series []prompb.TimeSeries) []RecordedSeries {
	out := make([]RecordedSeries, 0, len(series))
	for _, ts := range series {
		labels := make([][2]string, 0, len(ts.Labels))
		for _, l := range ts.Labels {
			labels = append(labels, [2]string{l.Name, l.Value})
		}
		samples := make([]RecordedSample, 0, len(ts.Samples))
		for _, s := range ts.Samples {
			samples = append(samples, RecordedSample{TS: s.Timestamp, Bits: strconv.FormatUint(math.Float64bits(s.Value), 10)})
		}
		out = append(out, RecordedSeries{Labels: labels, Samples: samples})
	}
	return out
}

// ToTimeSeries is the wire form of a recorded scrape.
func (r RecordedSeries) ToTimeSeries() (prompb.TimeSeries, error) {
	labels := make([]prompb.Label, 0, len(r.Labels))
	for _, l := range r.Labels {
		labels = append(labels, prompb.Label{Name: l[0], Value: l[1]})
	}
	samples := make([]prompb.Sample, 0, len(r.Samples))
	for _, s := range r.Samples {
		bits, err := strconv.ParseUint(s.Bits, 10, 64)
		if err != nil {
			return prompb.TimeSeries{}, err
		}
		samples = append(samples, prompb.Sample{Timestamp: s.TS, Value: math.Float64frombits(bits)})
	}
	sort.Slice(labels, func(i, j int) bool { return labels[i].Name < labels[j].Name })
	return prompb.TimeSeries{Labels: labels, Samples: samples}, nil
}

// LoadFixture reads a recorded fixture directory.
func LoadFixture(dir string) (Fixture, error) {
	f := Fixture{Dir: dir}
	meta := FixtureMeta{}
	raw, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		return f, err
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return f, err
	}
	f.EndMs = meta.EndMs
	for i := 0; i < meta.Payloads; i++ {
		body, err := os.ReadFile(filepath.Join(dir, "payloads", fmt.Sprintf("%03d.om", i)))
		if err != nil {
			return f, err
		}
		f.Payloads = append(f.Payloads, compliance.ScrapePayload{Text: string(body)})
	}
	lines, err := os.Open(filepath.Join(dir, "pushed.jsonl"))
	if err != nil {
		return f, err
	}
	defer lines.Close()
	scanner := bufio.NewScanner(lines)
	scanner.Buffer(make([]byte, 1<<20), 1<<24)
	for scanner.Scan() {
		var recorded []RecordedSeries
		if err := json.Unmarshal(scanner.Bytes(), &recorded); err != nil {
			return f, err
		}
		series := make([]prompb.TimeSeries, 0, len(recorded))
		for _, r := range recorded {
			ts, err := r.ToTimeSeries()
			if err != nil {
				return f, err
			}
			series = append(series, ts)
		}
		f.Pushed = append(f.Pushed, series)
	}
	return f, scanner.Err()
}

// WriteFixtureMeta closes a recorded fixture: it counts the recorded payloads and pushed scrapes,
// takes `end` from the newest recorded sample, and writes `meta.json`.
func WriteFixtureMeta(dir string, interval time.Duration, job string) error {
	payloads, err := filepath.Glob(filepath.Join(dir, "payloads", "*.om"))
	if err != nil {
		return err
	}
	meta := FixtureMeta{IntervalMs: interval.Milliseconds(), Job: job, Payloads: len(payloads)}
	lines, err := os.Open(filepath.Join(dir, "pushed.jsonl"))
	if err != nil {
		return err
	}
	defer lines.Close()
	scanner := bufio.NewScanner(lines)
	scanner.Buffer(make([]byte, 1<<20), 1<<24)
	for scanner.Scan() {
		var recorded []RecordedSeries
		if err := json.Unmarshal(scanner.Bytes(), &recorded); err != nil {
			return err
		}
		meta.Pushed += len(recorded)
		for _, series := range recorded {
			for _, sample := range series.Samples {
				meta.EndMs = max(meta.EndMs, sample.TS)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if meta.Pushed == 0 || meta.EndMs == 0 {
		return fmt.Errorf("fixture %s recorded no samples", dir)
	}
	body, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "meta.json"), append(body, '\n'), 0o600)
}

// MergeSeries folds scrapes into one series per label set, the way a store does: a later sample on
// an identical timestamp wins. Comparing a digest of raw scrapes with a digest of what a store
// returned only works after this fold.
func MergeSeries(scrapes [][]prompb.TimeSeries, prefix string) []prompb.TimeSeries {
	type acc struct {
		labels  []prompb.Label
		samples map[int64]float64
	}
	byKey := map[string]*acc{}
	var keys []string
	for _, ts := range Flatten(scrapes, prefix) {
		labels := make([]prompb.Label, len(ts.Labels))
		copy(labels, ts.Labels)
		sort.Slice(labels, func(i, j int) bool { return labels[i].Name < labels[j].Name })
		key := ""
		for _, l := range labels {
			key += l.Name + "\x00" + l.Value + "\x01"
		}
		entry, ok := byKey[key]
		if !ok {
			entry = &acc{labels: labels, samples: map[int64]float64{}}
			byKey[key] = entry
			keys = append(keys, key)
		}
		for _, s := range ts.Samples {
			entry.samples[s.Timestamp] = s.Value
		}
	}
	out := make([]prompb.TimeSeries, 0, len(keys))
	for _, key := range keys {
		entry := byKey[key]
		samples := make([]prompb.Sample, 0, len(entry.samples))
		for ts, value := range entry.samples {
			samples = append(samples, prompb.Sample{Timestamp: ts, Value: value})
		}
		out = append(out, prompb.TimeSeries{Labels: entry.labels, Samples: samples})
	}
	return out
}

// SampleDigest is the canonical digest of a set of series: labels sorted, samples in timestamp
// order, values as IEEE-754 bits. Counts alone cannot tell a lost sample from a changed one.
func SampleDigest(series []prompb.TimeSeries) string {
	type entry struct {
		labels  string
		samples []prompb.Sample
	}
	entries := make([]entry, 0, len(series))
	for _, ts := range series {
		labels := make([]prompb.Label, len(ts.Labels))
		copy(labels, ts.Labels)
		sort.Slice(labels, func(i, j int) bool { return labels[i].Name < labels[j].Name })
		key := ""
		for _, l := range labels {
			key += l.Name + "\x00" + l.Value + "\x01"
		}
		samples := make([]prompb.Sample, len(ts.Samples))
		copy(samples, ts.Samples)
		sort.Slice(samples, func(i, j int) bool { return samples[i].Timestamp < samples[j].Timestamp })
		entries = append(entries, entry{labels: key, samples: samples})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].labels < entries[j].labels })
	sum := sha256.New()
	for _, e := range entries {
		fmt.Fprintf(sum, "%s|%d\n", e.labels, len(e.samples))
		for _, s := range e.samples {
			fmt.Fprintf(sum, "%d:%016x\n", s.Timestamp, math.Float64bits(s.Value))
		}
	}
	return hex.EncodeToString(sum.Sum(nil))
}

// PushedDigest is the digest of everything a fixture's scrapes put into a store, restricted to
// series whose `__name__` starts with `prefix` (empty = every series).
func (f Fixture) PushedDigest(prefix string) string {
	var all []prompb.TimeSeries
	for _, scrape := range f.Pushed {
		for _, ts := range scrape {
			if prefix != "" && !hasMetricPrefix(ts, prefix) {
				continue
			}
			all = append(all, ts)
		}
	}
	return SampleDigest(all)
}

func hasMetricPrefix(ts prompb.TimeSeries, prefix string) bool {
	for _, l := range ts.Labels {
		if l.Name == model.MetricNameLabel {
			return len(l.Value) >= len(prefix) && l.Value[:len(prefix)] == prefix
		}
	}
	return false
}

// SampleCount counts the samples a fixture pushes for a metric prefix.
func (f Fixture) SampleCount(prefix string) int {
	return CountSamples(f.Pushed, prefix)
}

// Flatten returns every series of the given scrapes whose metric name has `prefix`.
func Flatten(scrapes [][]prompb.TimeSeries, prefix string) []prompb.TimeSeries {
	var out []prompb.TimeSeries
	for _, scrape := range scrapes {
		for _, ts := range scrape {
			if prefix == "" || hasMetricPrefix(ts, prefix) {
				out = append(out, ts)
			}
		}
	}
	return out
}

// CountSamples counts the samples of the given scrapes whose metric name has `prefix`.
func CountSamples(scrapes [][]prompb.TimeSeries, prefix string) int {
	total := 0
	for _, ts := range Flatten(scrapes, prefix) {
		total += len(ts.Samples)
	}
	return total
}

// HeadWindowFilter drops the samples a Prometheus head would reject, the same way the scraper does:
// everything older than half a head chunk range. A replay must apply it, or it compares a store that
// kept the sample with a reference that dropped it.
func HeadWindowFilter(scrapes [][]prompb.TimeSeries, now time.Time) ([][]prompb.TimeSeries, int) {
	cutoff := now.Add(-HeadChunkRange / 2).UnixMilli()
	dropped := 0
	out := make([][]prompb.TimeSeries, 0, len(scrapes))
	for _, scrape := range scrapes {
		kept := make([]prompb.TimeSeries, 0, len(scrape))
		for _, ts := range scrape {
			samples := make([]prompb.Sample, 0, len(ts.Samples))
			for _, s := range ts.Samples {
				if s.Timestamp < cutoff {
					dropped++
					continue
				}
				samples = append(samples, s)
			}
			if len(samples) > 0 {
				kept = append(kept, prompb.TimeSeries{Labels: ts.Labels, Samples: samples})
			}
		}
		out = append(out, kept)
	}
	return out, dropped
}
