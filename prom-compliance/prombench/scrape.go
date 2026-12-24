package prombench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/prompb"
)

// Scraper scrapes a float-only exposition endpoint and pushes every sample to tmb-server over
// Remote Write 1.0, keeping the exposition's own timestamps.
//
// It does the job a scraper Prometheus would do, because Prometheus itself refuses to: its remote
// write never backfills, it drops every sample whose timestamp is not newer than the moment the
// process started (tsdb/wlog/watcher.go, `if s.T > w.startTimestamp`, set from `time.Now()` in
// `(*Watcher).loop`). The CNCF compliance suite replays a 70-minute history into a target that has
// just started, so a scraper Prometheus forwards only its own `up`/`scrape_*` series and none of
// the replayed samples.
type Scraper struct {
	// TargetURL is the exposition endpoint the suite's replay server listens on.
	TargetURL string
	JobName   string
	Interval  time.Duration
	Server    *Tmb
	// Log receives scrape errors; nil discards them.
	Log io.Writer
	// RecordDir, when set, freezes the replay: one `<NNN>.om` file per scrape with the raw
	// exposition body, and `pushed.jsonl` with the exact series each scrape handed the store.
	RecordDir string

	// maxSeen is the newest timestamp appended so far: the target's head rejects anything older
	// than `maxSeen - headChunkRange/2`, exactly like a Prometheus head does.
	maxSeen int64
	// scrapes counts the exposition bodies served, for the recorded file names.
	scrapes int
	// done is closed once the target served an empty exposition *and* the scrape before it was
	// acknowledged: the explicit end of the replay, unlike "the newest sample stopped moving".
	done      chan struct{}
	initOnce  sync.Once
	closeOnce sync.Once
}

// HeadChunkRange is Prometheus's default TSDB head chunk range; its head only accepts samples
// newer than half of it.
const HeadChunkRange = 2 * time.Hour

// Done is closed once the target has served an empty exposition and every sample of the replay has
// been acknowledged by the store: the ingest is over, not merely quiet.
func (s *Scraper) Done() <-chan struct{} {
	s.initOnce.Do(func() { s.done = make(chan struct{}) })
	return s.done
}

// Run scrapes until ctx is done.
func (s *Scraper) Run(ctx context.Context) error {
	log := s.Log
	if log == nil {
		log = io.Discard
	}
	if s.maxSeen == 0 {
		s.maxSeen = nowMs()
	}
	s.Done() // allocate before anyone can wait on it
	done := s.done
	ticker := time.NewTicker(s.Interval)
	defer ticker.Stop()
	for {
		samples, empty, err := s.scrape(ctx)
		if err != nil {
			if ctx.Err() == nil { // a scrape cut off by shutdown is expected
				fmt.Fprintf(log, "scrape %s: %v\n", s.TargetURL, err)
			}
		} else {
			if err := s.push(ctx, samples); err != nil {
				return err
			}
			if empty {
				s.closeOnce.Do(func() { close(done) })
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// scrape fetches one exposition and returns its float series plus `up`, the series Prometheus
// reports to say whether the scrape worked.
func (s *Scraper) scrape(ctx context.Context) ([]prompb.TimeSeries, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.TargetURL, nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Accept", string(expfmt.NewFormat(expfmt.TypeOpenMetrics)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("status %d", resp.StatusCode)
	}

	scrapedAt := model.Time(nowMs())
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, false, err
	}
	if s.RecordDir != "" {
		name := fmt.Sprintf("%03d.om", s.scrapes)
		if err := os.WriteFile(filepath.Join(s.RecordDir, "payloads", name), body, 0o600); err != nil {
			return nil, false, err
		}
	}
	s.scrapes++
	decoder := &expfmt.SampleDecoder{
		Dec:  expfmt.NewDecoder(bytes.NewReader(body), expfmt.NewFormat(expfmt.TypeOpenMetrics)),
		Opts: &expfmt.DecodeOptions{Timestamp: scrapedAt},
	}
	// Prometheus refuses a sample older than `maxSeen - chunkRange/2` (`appendableMinValidTime`,
	// tsdb/head_append.go). The reference target therefore loses the oldest part of the replayed
	// history; trim the target the same way, or the comparison sees more data than the reference.
	minValid := s.maxSeen - HeadChunkRange.Milliseconds()/2
	var series []prompb.TimeSeries
	decoded := 0
	for {
		var vector model.Vector
		if err := decoder.Decode(&vector); err == io.EOF {
			break
		} else if err != nil {
			return nil, false, err
		}
		for _, sample := range vector {
			decoded++
			ts := int64(sample.Timestamp)
			if ts < minValid {
				continue
			}
			s.maxSeen = max(s.maxSeen, ts)
			labels := s.labels(sample.Metric)
			series = append(series, prompb.TimeSeries{Labels: labels, Samples: []prompb.Sample{{Value: float64(sample.Value), Timestamp: ts}}})
		}
	}
	// The suite's replayer serves an empty exposition once its payload sequence is exhausted: that is
	// the end of the input, and the only signal the ingest wait can trust. Count what the exposition
	// carried, not what survived the head-window trim: the oldest payloads are trimmed to nothing and
	// are not the end of anything.
	empty := decoded == 0
	series = append(series, prompb.TimeSeries{
		Labels:  s.labels(model.Metric{model.MetricNameLabel: "up"}),
		Samples: []prompb.Sample{{Value: 1, Timestamp: int64(scrapedAt)}},
	})
	s.maxSeen = max(s.maxSeen, int64(scrapedAt))
	return series, empty, nil
}

// labels keeps the exposition's own labels and only fills in a target label the series does not
// carry itself (`honor_labels: true`, see `mutateSampleLabels` in Prometheus's scrape loop).
func (s *Scraper) labels(metric model.Metric) []prompb.Label {
	labels := make([]prompb.Label, 0, len(metric)+2)
	for name, value := range metric {
		labels = append(labels, prompb.Label{Name: string(name), Value: string(value)})
	}
	for _, target := range []prompb.Label{{Name: "job", Value: s.JobName}, {Name: "instance", Value: s.TargetURL}} {
		if metric[model.LabelName(target.Name)] == "" {
			labels = append(labels, target)
		}
	}
	sort.Slice(labels, func(i, j int) bool { return labels[i].Name < labels[j].Name })
	return labels
}

// push sends the samples in Remote Write batches of `batchSamples`.
func (s *Scraper) push(ctx context.Context, series []prompb.TimeSeries) error {
	const batchSamples = 2000
	for start := 0; start < len(series); start += batchSamples {
		end := min(start+batchSamples, len(series))
		if _, err := s.Server.WriteRemote(ctx, series[start:end]); err != nil {
			return err
		}
	}
	if s.RecordDir != "" {
		// Only what was acknowledged, and only the exposition's own series: the synthesized `up`
		// sample carries wall clock, which a replay must never depend on.
		recorded, err := json.Marshal(RecordSeries(withoutUp(series)))
		if err != nil {
			return err
		}
		f, err := os.OpenFile(filepath.Join(s.RecordDir, "pushed.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		if _, err := f.Write(append(recorded, '\n')); err != nil {
			return err
		}
	}
	return nil
}

// withoutUp drops the scraped `up` series: it is the scraper's own, stamped with wall clock.
func withoutUp(series []prompb.TimeSeries) []prompb.TimeSeries {
	out := series[:0:0]
	for _, ts := range series {
		up := false
		for _, l := range ts.Labels {
			if l.Name == model.MetricNameLabel && l.Value == "up" {
				up = true
			}
		}
		if !up {
			out = append(out, ts)
		}
	}
	return out
}

func nowMs() int64 { return time.Now().UnixMilli() }
