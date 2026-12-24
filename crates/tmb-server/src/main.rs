//! `tmb-server` binary: S3 WAL + `.tmb` blocks behind Prometheus Remote Write/Read.

use std::collections::HashMap;

use clap::Parser;
use tmb_server::{ensure_bucket, http, s3_store, Config, LevelConfig, S3Profile, Server, StoreConfig};
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(about = "Prometheus remote-write server over S3 `.tmb` blocks")]
struct Args {
    /// HTTP listen address. Defaults to `0.0.0.0:$PORT` when `PORT` is set (Railway), else
    /// `127.0.0.1:9099`.
    #[arg(long, env = "TMB_LISTEN", default_value = "")]
    listen: String,
    /// S3 endpoint of the default store (e.g. http://127.0.0.1:7070). Backs the WAL, catalog and
    /// any level not reassigned via `--level-stores`.
    #[arg(long, env = "TMB_S3_ENDPOINT", default_value = "http://127.0.0.1:7070")]
    endpoint: String,
    #[arg(long, env = "TMB_S3_BUCKET", default_value = "tmb-bench")]
    bucket: String,
    /// S3 access key (default matches `scripts/local-s3.sh`).
    #[arg(long, env = "AWS_ACCESS_KEY_ID", default_value = "tmbadmin")]
    access_key: String,
    /// S3 secret key.
    #[arg(long, env = "AWS_SECRET_ACCESS_KEY", default_value = "tmbsecret123")]
    secret_key: String,
    /// Additional named stores, `name=endpoint,bucket,access_key,secret_key` separated by `;`.
    /// Levels reference them via `--level-stores`.
    #[arg(long, env = "TMB_STORES", value_delimiter = ';')]
    stores: Vec<String>,
    /// Key prefix of the WAL, cursor and blocks.
    #[arg(long, env = "TMB_PREFIX", default_value = "tmb-server")]
    prefix: String,
    /// Group-commit interval of one shard in milliseconds.
    #[arg(long, default_value_t = 500)]
    wal_interval_ms: u64,
    /// Independent WAL shards: one group commit at a time on a single node beats splitting the
    /// same writers across shards that each sit out their commit timer (see Task 11).
    #[arg(long, default_value_t = 1)]
    wal_shards: usize,
    /// Flush the pending group early once it holds this many bytes.
    #[arg(long, default_value_t = 4 << 20)]
    wal_max_bytes: usize,
    /// Ack a write only once its fragment is on S3.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    sync_wal: bool,
    /// Seal the hot memtable into an L0 block every N seconds.
    #[arg(long, default_value_t = 30)]
    flush_interval_s: u64,
    /// ... or as soon as it holds this many samples.
    #[arg(long, default_value_t = 250_000)]
    flush_max_samples: usize,
    /// Default blocks merged per compaction at each level (overridden per level by `--level-fanins`).
    #[arg(long, env = "TMB_COMPACT_FANIN", default_value_t = 4)]
    compact_fanin: usize,
    #[arg(long, env = "TMB_COMPACT_INTERVAL_S", default_value_t = 60)]
    compact_interval_s: u64,
    /// Number of block levels (L0..L{n-1}). The top level is never compacted.
    /// Default 3 = L0→L1→L2. Set to 4 for L0→L1→L2→L3, etc.
    #[arg(long, env = "TMB_COMPACT_LEVELS", default_value_t = 3)]
    compact_levels: u8,
    /// Per-level fanin, comma-separated (e.g. `10,10,4`). Overrides `--compact-fanin` per level.
    #[arg(long, env = "TMB_LEVEL_FANINS", value_delimiter = ',')]
    level_fanins: Vec<usize>,
    /// Per-level store name, comma-separated (e.g. `default,default,regional`). Each name must be
    /// `default` or one of the `--stores` entries.
    #[arg(long, env = "TMB_LEVEL_STORES", value_delimiter = ',')]
    level_stores: Vec<String>,
    /// Simulated S3 latency: `local` (raw loopback), `zonal` (3 ms + 250 MiB/s) or `regional`
    /// (25 ms + 100 MiB/s).
    #[arg(long, default_value = "local")]
    s3_profile: S3Profile,
    /// How long a catalog listing may be served from memory; `0` reads S3 on every query.
    #[arg(long, default_value_t = 1000)]
    catalog_cache_ms: u64,
    /// Bearer token required on read endpoints. Unset leaves them open.
    #[arg(long, env = "TMB_READ_TOKEN")]
    read_token: Option<String>,
    /// Bearer token required on write endpoints. Unset leaves them open.
    #[arg(long, env = "TMB_WRITE_TOKEN")]
    write_token: Option<String>,
}

/// Parse one `--stores` entry: `name=endpoint,bucket,access_key,secret_key`.
fn parse_store(entry: &str) -> Result<(String, StoreConfig), String> {
    let (name, rest) = entry
        .split_once('=')
        .ok_or_else(|| format!("store '{entry}': expected name=endpoint,bucket,access_key,secret_key"))?;
    let parts: Vec<&str> = rest.split(',').collect();
    if parts.len() != 4 {
        return Err(format!(
            "store '{name}': expected endpoint,bucket,access_key,secret_key, got {} fields",
            parts.len()
        ));
    }
    Ok((
        name.to_string(),
        StoreConfig {
            endpoint: parts[0].to_string(),
            bucket: parts[1].to_string(),
            access_key: parts[2].to_string(),
            secret_key: parts[3].to_string(),
        },
    ))
}

impl Args {
    fn build_config(&self) -> Result<Config, String> {
        let mut stores = HashMap::new();
        stores.insert(
            "default".into(),
            StoreConfig {
                endpoint: self.endpoint.clone(),
                bucket: self.bucket.clone(),
                access_key: self.access_key.clone(),
                secret_key: self.secret_key.clone(),
            },
        );
        for entry in &self.stores {
            let (name, cfg) = parse_store(entry)?;
            stores.insert(name, cfg);
        }

        let n = self.compact_levels as usize;
        let levels: Vec<LevelConfig> = (0..n)
            .map(|i| LevelConfig {
                fanin: self.level_fanins.get(i).copied().unwrap_or(self.compact_fanin),
                store: self.level_stores.get(i).cloned().unwrap_or_else(|| "default".into()),
            })
            .collect();
        for (i, level) in levels.iter().enumerate() {
            if !stores.contains_key(&level.store) {
                return Err(format!("L{i} names store '{}' which is not configured", level.store));
            }
        }

        Ok(Config {
            listen: self.listen.clone(),
            stores,
            levels,
            prefix: self.prefix.clone(),
            wal_interval_ms: self.wal_interval_ms,
            wal_shards: self.wal_shards,
            wal_max_bytes: self.wal_max_bytes,
            sync_wal: self.sync_wal,
            flush_interval_s: self.flush_interval_s,
            flush_max_samples: self.flush_max_samples,
            compact_interval_s: self.compact_interval_s,
            s3_profile: self.s3_profile,
            catalog_cache_ms: self.catalog_cache_ms,
            read_token: self.read_token.clone(),
            write_token: self.write_token.clone(),
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = Args::parse();
    if args.listen.is_empty() {
        args.listen = match std::env::var("PORT") {
            Ok(port) => format!("0.0.0.0:{port}"),
            Err(_) => "127.0.0.1:9099".into(),
        };
    }
    // Quiet unless RUST_LOG asks for more: `RUST_LOG=tmb_server=info` prints one line per flush,
    // compaction, WAL commit and request span (`=debug` adds every single S3 request).
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("tmb_server=warn")))
        .with_span_events(FmtSpan::CLOSE)
        .with_writer(std::io::stderr)
        .init();

    let cfg = args.build_config().map_err(|e| format!("invalid configuration: {e}"))?;

    // Build one S3 client per named store, creating the bucket first when it does not exist yet.
    let region = std::env::var("TMB_S3_REGION").unwrap_or_else(|_| "us-east-1".into());
    let mut stores: HashMap<String, std::sync::Arc<dyn object_store::ObjectStore>> = HashMap::new();
    for (name, sc) in &cfg.stores {
        if sc.endpoint.starts_with("http://") {
            match ensure_bucket(&sc.endpoint, &sc.bucket, &sc.access_key, &sc.secret_key, &region).await {
                Ok(()) => eprintln!("tmb-server: bucket '{}' ready on store '{name}'", sc.bucket),
                Err(e) => eprintln!("tmb-server: ensure_bucket on store '{name}' failed (continuing): {e}"),
            }
        }
        stores.insert(name.clone(), s3_store(&sc.endpoint, &sc.bucket, &sc.access_key, &sc.secret_key)?);
    }

    let server = Server::open_multi(stores, cfg.clone()).await?;
    server.start().await;
    let listener = tokio::net::TcpListener::bind(&cfg.listen).await?;
    let store_desc =
        cfg.levels.iter().enumerate().map(|(i, l)| format!("L{i}={}", l.store)).collect::<Vec<_>>().join(",");
    eprintln!(
        "tmb-server listening on http://{} (stores {}, prefix {}, profile {})",
        cfg.listen, store_desc, cfg.prefix, cfg.s3_profile
    );
    axum::serve(listener, http::router(server))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
