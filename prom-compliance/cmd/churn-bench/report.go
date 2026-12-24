package main

import (
	"fmt"
	"os"
	"sort"
	"strings"
)

func thousands(n int64) string {
	s := fmt.Sprintf("%d", n)
	var out []byte
	for i := len(s); i > 0; i -= 3 {
		start := max(i-3, 0)
		if len(out) > 0 {
			out = append([]byte{','}, out...)
		}
		out = append([]byte(s[start:i]), out...)
	}
	return string(out)
}

func millis(d int64) string { return fmt.Sprintf("%.1f ms", float64(d)/1000) }

func msF(v float64) string { return fmt.Sprintf("%.1f", v) }

func mib(n int64) string { return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20)) }

// shorten shortens a byte count for a table cell.
func shorten(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	default:
		return fmt.Sprintf("%d B", n)
	}
}

func perSample(bytes, samples int64) string {
	if samples == 0 {
		return "0"
	}
	return fmt.Sprintf("%.2f", float64(bytes)/float64(samples))
}

func sortFloats(values []float64) { sort.Float64s(values) }

// xrayTable renders the per-query breakdown of one profile.
func xrayTable(rows []xray) string {
	var b strings.Builder
	b.WriteString("| Alert | PromQL total | Remote Reads | Server total | Catalog | Scan | S3 I/O | S3 GETs | S3 bytes | Merge | Encode | Series | Samples |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rows {
		fmt.Fprintf(&b, "| %s | %s ms | %d | %s ms | %s ms | %s ms | %s ms | %s | %s | %s ms | %s ms | %s | %s |\n",
			r.alert, msF(r.promqlMs), r.reads, msF(r.serverMs), msF(r.catalog), msF(r.scan), msF(r.s3io),
			thousands(r.gets), shorten(r.bytes), msF(r.merge), msF(r.encode), thousands(r.series), thousands(r.samples))
	}
	return b.String()
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
