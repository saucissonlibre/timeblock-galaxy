package main

import (
	"fmt"
	"os"
	"strings"
	"time"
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

func msF(v float64) string { return fmt.Sprintf("%.1f", v) }

func mib(n int64) string { return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20)) }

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

func durStr(d time.Duration) string { return d.Round(time.Millisecond).String() }

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

func xrayTable(rows []xrayRow) string {
	var b strings.Builder
	b.WriteString("| Query | Wall | Server | S3 GETs | S3 bytes | Blocks | Series | Samples | Result |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rows {
		fmt.Fprintf(&b, "| %s | %s ms | %s ms | %s | %s | %s | %s | %s | %s |\n",
			r.name, msF(r.wallMs), msF(r.serverMs), thousands(r.gets), shorten(r.bytes),
			thousands(r.blocks), thousands(r.series), thousands(r.samples), r.summary)
	}
	return b.String()
}
