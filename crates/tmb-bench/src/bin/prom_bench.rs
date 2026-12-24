use std::sync::Arc;

use clap::Parser;
use object_store::aws::AmazonS3Builder;
use tmb_bench::latency::LatencyProfile;
use tmb_bench::prom_bench::{self, Fixture};

/// `.tmb` v2 runner for the upstream Prometheus BenchmarkSelect head-to-head:
/// generates the exact Go-harness fixture, verifies TSDB reference digests bit-for-bit,
/// benchmarks cold/warm per S3 latency profile, prints the combined Markdown report.
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "a")]
    suite: String,
    #[arg(long, default_value_t = 0)]
    instances: usize,
    #[arg(long, default_value_t = 0)]
    zones: usize,
    #[arg(long, default_value_t = 0)]
    samples_per_series: usize,
    #[arg(long, default_value_t = 15_000)]
    step_ms: i64,
    #[arg(long, default_value_t = 9)]
    runs: usize,
    #[arg(long, value_delimiter = ',', default_value = "local,zonal,regional")]
    profiles: Vec<LatencyProfile>,
    #[arg(long, default_value = "http://127.0.0.1:7070")]
    endpoint: String,
    #[arg(long, default_value = "tmb-bench")]
    bucket: String,
    /// Go-harness JSON with the TSDB reference digests + parquet-common timings.
    #[arg(long)]
    reference: String,
    /// Output JSON path for this runner's measurements (Markdown is written next to it).
    #[arg(long)]
    out: String,
}

#[tokio::main]
async fn main() -> tmb_bench::BResult<()> {
    let a = Args::parse();
    let s3 = AmazonS3Builder::new()
        .with_endpoint(&a.endpoint)
        .with_bucket_name(&a.bucket)
        .with_access_key_id("tmbadmin")
        .with_secret_access_key("tmbsecret123")
        .with_region("us-east-1")
        .with_allow_http(true)
        .build()?;
    // 0 = use the suite's fixture defaults (Suite A: 100 instances/10 zones/1 sample,
    // Suite B: 20/5/60), matching the Go harness.
    let mut fx = Fixture::suite(&a.suite)?;
    if a.instances > 0 {
        fx.instances = a.instances;
    }
    if a.zones > 0 {
        fx.zones = a.zones;
    }
    if a.samples_per_series > 0 {
        fx.samples_per_series = a.samples_per_series;
    }
    fx.step_ms = a.step_ms;
    let md = prom_bench::run(&a.suite, fx, a.runs, &a.profiles, Arc::new(s3), &a.reference, &a.out).await?;
    println!("{md}");
    Ok(())
}
