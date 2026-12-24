package main

// Timing is one measured (case, profile, mode) cell, serialized for the Rust report builder.
type Timing struct {
	ID        string  `json:"id"`
	Profile   string  `json:"profile"` // local-disk | local | zonal | regional
	Mode      string  `json:"mode"`    // cold | warm
	P50Ms     float64 `json:"p50_ms"`
	P95Ms     float64 `json:"p95_ms"`
	Gets      uint64  `json:"gets"`
	Heads     uint64  `json:"heads"`
	Lists     uint64  `json:"lists"`
	BytesRead uint64  `json:"bytes_read"`
}

// DigestJSON is one query's verified digest (TSDB reference).
type DigestJSON struct {
	ID          string    `json:"id"`
	SeriesCount uint64    `json:"series_count"`
	SampleCount uint64    `json:"sample_count"`
	SumHash     [2]uint64 `json:"sum_hash"`
	XorHash     [2]uint64 `json:"xor_hash"`
}

// Report is the full Go-harness output consumed by the Rust prom_bench runner.
type Report struct {
	Suite            string `json:"suite"`
	Series           int    `json:"series"`
	SamplesPerSeries int    `json:"samples_per_series"`
	StepMs           int64  `json:"step_ms"`
	Runs             int    `json:"runs"`
	Tsdb             struct {
		BlockBytes int64        `json:"block_bytes"`
		Queries    []DigestJSON `json:"queries"`
		Timings    []Timing     `json:"timings"`
	} `json:"tsdb"`
	Parquet struct {
		LabelsBytes int64    `json:"labels_bytes"`
		ChunksBytes int64    `json:"chunks_bytes"`
		Timings     []Timing `json:"timings"`
	} `json:"parquet"`
}

func digestJSON(id string, d Digest) DigestJSON {
	return DigestJSON{ID: id, SeriesCount: d.SeriesCount, SampleCount: d.SampleCount, SumHash: d.SumHash, XorHash: d.XorHash}
}

func (d DigestJSON) equal(o Digest) bool {
	return d.SeriesCount == o.SeriesCount && d.SampleCount == o.SampleCount && d.SumHash == o.SumHash && d.XorHash == o.XorHash
}

func (t Timing) withProfile(p string, lat []float64, snap LatencySnapshot) Timing {
	out := t
	out.Profile = p
	out.P50Ms = percentile(lat, 0.50)
	out.P95Ms = percentile(lat, 0.95)
	out.Gets, out.Heads, out.Lists, out.BytesRead = snap.Gets, snap.Heads, snap.Lists, snap.Bytes
	return out
}
