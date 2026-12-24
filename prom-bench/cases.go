package main

import (
	"fmt"

	"github.com/prometheus/prometheus/model/labels"
)

// Case is one of the 11 upstream BenchmarkSelect cases, verbatim.
type Case struct {
	Name     string
	Matchers []*labels.Matcher
}

// BenchmarkCases is the exact `benchmarkCases` list from
// prometheus-community/parquet-common@718af263 queryable/parquet_queryable_test.go.
// Prometheus regex matchers are full-string anchored.
func BenchmarkCases() []Case {
	mk := func(typ labels.MatchType, name, val string) *labels.Matcher {
		return labels.MustNewMatcher(typ, name, val)
	}
	eqM := func(name, val string) *labels.Matcher { return mk(labels.MatchEqual, name, val) }
	reM := func(name, val string) *labels.Matcher { return mk(labels.MatchRegexp, name, val) }
	nreM := func(name, val string) *labels.Matcher { return mk(labels.MatchNotRegexp, name, val) }
	return []Case{
		{
			Name: "SingleMetricAllSeries",
			Matchers: []*labels.Matcher{
				eqM("__name__", "test_metric_1"),
			},
		},
		{
			Name: "SingleMetricReducedSeries",
			Matchers: []*labels.Matcher{
				eqM("__name__", "test_metric_1"),
				eqM("instance", "instance-1"),
			},
		},
		{
			Name: "SingleMetricOneSeries",
			Matchers: []*labels.Matcher{
				eqM("__name__", "test_metric_1"),
				eqM("instance", "instance-2"),
				eqM("region", "region-1"),
				eqM("zone", "zone-3"),
				eqM("service", "service-10"),
				eqM("environment", "environment-1"),
			},
		},
		{
			Name: "SingleMetricSparseSeries",
			Matchers: []*labels.Matcher{
				eqM("__name__", "test_metric_1"),
				eqM("service", "service-1"),
				eqM("environment", "environment-0"),
			},
		},
		{
			Name: "NonExistentSeries",
			Matchers: []*labels.Matcher{
				eqM("__name__", "test_metric_1"),
				eqM("environment", "non-existent-environment"),
			},
		},
		{
			Name: "MultipleMetricsRange",
			Matchers: []*labels.Matcher{
				reM("__name__", "test_metric_[1-5]"),
			},
		},
		{
			Name: "MultipleMetricsSparse",
			Matchers: []*labels.Matcher{
				reM("__name__", "test_metric_(1|5|10|15|20)"),
			},
		},
		{
			Name: "NegativeRegexSingleMetric",
			Matchers: []*labels.Matcher{
				eqM("__name__", "test_metric_1"),
				nreM("instance", "(instance-1.*|instance-2.*)"),
			},
		},
		{
			Name: "NegativeRegexMultipleMetrics",
			Matchers: []*labels.Matcher{
				reM("__name__", "test_metric_[1-3]"),
				nreM("instance", "(instance-1.*|instance-2.*)"),
			},
		},
		{
			Name: "ExpensiveRegexSingleMetric",
			Matchers: []*labels.Matcher{
				eqM("__name__", "test_metric_1"),
				reM("instance", "(container-1|instance-2|container-3|instance-4|container-5)"),
			},
		},
		{
			Name: "ExpensiveRegexMultipleMetrics",
			Matchers: []*labels.Matcher{
				reM("__name__", "test_metric_[1-3]"),
				reM("instance", "(instance-1|instance-2|instance-3|instance-4|instance-5)"),
			},
		},
	}
}

func (c Case) String() string { return fmt.Sprintf("%s (%d matchers)", c.Name, len(c.Matchers)) }
