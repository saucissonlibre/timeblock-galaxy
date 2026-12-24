package promcompliance

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/compliance/promql"
	"github.com/prometheus/compliance/promql/config"

	"prom-compliance/prombench"
)

// nativeMetric is the one synthetic series family the suite exposes as a native histogram.
const nativeMetric = "demo_api_request_duration_native_seconds"

// TestPromQLComplianceFloat runs every float-sample case of the official CNCF
// `prometheus/compliance/promql` suite against `tmb-server` on live local S3.
//
// The native-histogram cases are listed and skipped, not silently passed: Remote Write 1.0 carries
// float samples only, so the scraper drops every native histogram sample before it can reach us.
func TestPromQLComplianceFloat(t *testing.T) {
	binary, err := prombench.PrometheusBinary()
	if err != nil {
		t.Fatalf("stock Prometheus binary: %v", err)
	}
	var floatCases, nativeCases []*config.TestCase
	for _, tc := range promql.ComplianceTests() {
		if strings.Contains(tc.Query, nativeMetric) {
			nativeCases = append(nativeCases, tc)
			continue
		}
		floatCases = append(floatCases, tc)
	}
	t.Logf("%d float-sample cases run, %d native-histogram cases skipped (Remote Write 1.0 is float-only)",
		len(floatCases), len(nativeCases))

	promql.RunTests(t,
		prometheusTarget{name: "reference-prometheus", binary: binary},
		tmbTarget{name: "tmb-server", binary: tmbServerBinary(t), prometheus: binary},
		floatCases,
	)

	for i, tc := range nativeCases {
		t.Run(fmt.Sprintf("native-histogram-unsupported/%02d", i), func(t *testing.T) {
			t.Skipf("native histograms are not carried by Remote Write 1.0: %s", tc.Query)
		})
	}
}

// tmbServerBinary is the release build of `tmb-server` of this checkout.
func tmbServerBinary(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "target/release/tmb-server")); err != nil {
		t.Fatalf("build it first: ./scripts/cargo.sh build --release --bin tmb-server: %v", err)
	}
	return filepath.Join(root, "target/release/tmb-server")
}
