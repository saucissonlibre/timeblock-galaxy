package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	prom_storage "github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// buildTSDB appends the deterministic fixture into a real on-disk TSDB block
// (tsdb.Open + append + Compact => clean immutable block, not just Head).
func buildTSDB(ctx context.Context, dir string, cfg FixtureConfig) (*tsdb.DB, *tsdb.Block, int64, error) {
	db, err := tsdb.Open(dir, promslog.NewNopLogger(), nil, tsdb.DefaultOptions(), nil)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("tsdb.Open: %w", err)
	}
	app := db.Appender(ctx)
	var appErr error
	mint0, maxt0 := int64(math.MaxInt64), int64(math.MinInt64)
	cfg.ForEachSeries(func(sid int, lbls labels.Labels) {
		if appErr != nil {
			return
		}
		for t := 0; t < cfg.SamplesPerSeries; t++ {
			ts := int64(t) * cfg.StepMs
			if _, err := app.Append(0, lbls, ts, SampleValue(sid, t)); err != nil {
				appErr = fmt.Errorf("series %d sample %d (ts=%d): %w", sid, t, ts, err)
				return
			}
			mint0 = min(mint0, ts)
			maxt0 = max(maxt0, ts)
		}
	})
	if appErr != nil {
		_ = db.Close()
		return nil, nil, 0, fmt.Errorf("app.Append: %w", appErr)
	}
	if err := app.Commit(); err != nil {
		_ = db.Close()
		return nil, nil, 0, fmt.Errorf("app.Commit: %w", err)
	}
	// Force the head flush: a fixture spanning a few ms is never "compactable" on its own.
	// RangeHead's maxt is exclusive, so pass last_ts + 1 to keep every sample in the block.
	if err := db.CompactHead(tsdb.NewRangeHead(db.Head(), mint0, maxt0+1)); err != nil {
		_ = db.Close()
		return nil, nil, 0, fmt.Errorf("db.Compact: %w", err)
	}
	blocks := db.Blocks()
	if len(blocks) != 1 {
		_ = db.Close()
		return nil, nil, 0, fmt.Errorf("expected 1 compacted block, got %d", len(blocks))
	}
	size, err := blockDirSize(blocks[0].Dir())
	if err != nil {
		_ = db.Close()
		return nil, nil, 0, fmt.Errorf("blockDirSize: %w", err)
	}
	return db, blocks[0], size, nil
}

// digestSeriesSet iterates a storage.SeriesSet and computes the verification digest.
// Used ONLY in the pre-timing verification pass — it builds canonical strings and
// hashes every sample, so it must never run inside a timed loop.
func digestSeriesSet(ss prom_storage.SeriesSet) (Digest, error) {
	var d Digest
	for ss.Next() {
		s := ss.At()
		d.Series()
		canonical := CanonicalFromLabels(s.Labels())
		it := s.Iterator(nil)
		for it.Next() != chunkenc.ValNone {
			t, v := it.At()
			d.Sample(canonical, t, math.Float64bits(v))
		}
		if err := it.Err(); err != nil {
			return Digest{}, err
		}
	}
	return d, ss.Err()
}

// consumeSeriesSet is the exact upstream BenchmarkSelect iteration loop for the timed
// loops: Select → ss.Next → s.At → chunk iterator → it.At, with zero string formatting
// and zero hashing.
func consumeSeriesSet(ss prom_storage.SeriesSet) error {
	for ss.Next() {
		s := ss.At()
		it := s.Iterator(nil)
		for it.Next() != chunkenc.ValNone {
			_, _ = it.At()
		}
		if err := it.Err(); err != nil {
			return err
		}
	}
	return ss.Err()
}

// blockDirSize sums the on-disk size of one TSDB block (index + chunks + meta.json + ...).
func blockDirSize(dir string) (int64, error) {
	var total int64
	err := filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total, err
}

// percentile of any (unsorted) slice: sorts a copy so p50 <= p95 always holds.
func percentile(in []float64, p float64) float64 {
	if len(in) == 0 {
		return 0
	}
	sorted := append([]float64(nil), in...)
	sort.Float64s(sorted)
	return sorted[int(math.Round(p*float64(len(sorted)-1)))]
}
