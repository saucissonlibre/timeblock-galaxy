//! HTTP API: Prometheus Remote Write 1.0 / Remote Read 1.0, the PromQL query endpoints, plus the
//! admin endpoints.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use tmb_promql::{PromqlError, SelectorMatchOp};

use crate::otlp;
use crate::proto;
use crate::proto::{CompiledQuery, Matcher, MatcherType};
use crate::server::Server;
use crate::Error;

pub fn router(server: Arc<Server>) -> Router {
    Router::new()
        .route("/api/v1/write", post(write))
        .route("/api/v1/read", post(read))
        .route("/api/v1/query", get(query).post(query))
        .route("/api/v1/query_range", get(query_range).post(query_range))
        .route("/api/v1/labels", get(labels).post(labels))
        .route("/api/v1/label/{label_name}/values", get(label_values).post(label_values))
        .route("/api/v1/series", get(series).post(series))
        .route("/v1/metrics", post(otlp_metrics))
        .route("/-/ready", get(ready))
        .route("/-/flush", post(flush))
        .route("/-/compact", post(compact))
        .route("/-/stats", get(stats))
        .route("/metrics", get(prometheus_metrics))
        .route("/-/queries", get(queries))
        .route("/-/queries/reset", post(queries_reset))
        .layer(axum::middleware::from_fn_with_state(server.clone(), auth))
        .with_state(server)
}

/// Bearer-token auth. Read endpoints check `read_token`, write endpoints check `write_token`,
/// admin endpoints (`/-/…`) check either. When the corresponding token is `None` the endpoint
/// is open. Health/readiness is always open so Railway can probe it.
async fn auth(State(server): State<Arc<Server>>, request: axum::extract::Request, next: Next) -> Response {
    let path = request.uri().path();
    if path == "/-/ready" {
        return next.run(request).await;
    }
    let is_write = path == "/api/v1/write" || path == "/v1/metrics";
    let is_admin = path.starts_with("/-/") && path != "/-/ready";
    let required = if is_write {
        server.cfg.write_token.as_deref()
    } else if is_admin {
        server.cfg.read_token.as_deref().or(server.cfg.write_token.as_deref())
    } else {
        server.cfg.read_token.as_deref()
    };
    if let Some(token) = required {
        let ok = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(|t| t == token)
            .unwrap_or(false);
        if !ok {
            server.stats.auth_failures.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
        }
    }
    next.run(request).await
}

/// `400` for anything the client sent wrong, `500` for our own failures.
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match self {
            Error::BadRequest(_)
            | Error::Snappy(_)
            | Error::Proto(_)
            | Error::Regex(_)
            | Error::Promql(PromqlError::Parse(_) | PromqlError::Unsupported(_)) => StatusCode::BAD_REQUEST,
            Error::Json(_)
            | Error::Tmb(_)
            | Error::Store(_)
            | Error::Io(_)
            | Error::WalCommit(_)
            | Error::Cas(_)
            | Error::Promql(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        // Never answer a 5xx silently: a remote read client treats it as a warning and an empty
        // result, so an unlogged failure here looks exactly like "this metric has no data".
        if status.is_server_error() {
            tracing::error!(%status, error = ?self, "request failed");
        }
        (status, self.to_string()).into_response()
    }
}

async fn write(State(server): State<Arc<Server>>, headers: HeaderMap, body: Bytes) -> Result<Response, Error> {
    let content_type = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
    if content_type.contains("io.prometheus.write.v2.Request") {
        let request = proto::decode_write_v2(&body)?;
        let samples_written: u64 = request.timeseries.iter().map(|ts| ts.samples.len() as u64).sum();
        let histograms_written: u64 = request.timeseries.iter().map(|ts| ts.histograms.len() as u64).sum();
        let series = request.into_tmb_series()?;
        server.write_series(series).await?;
        let mut headers = HeaderMap::new();
        // Prometheus Remote Write 2.0 spec headers, plus the older spelling some receivers use.
        for (name, value) in [
            ("x-prometheus-remote-write-samples-written", samples_written),
            ("x-prometheus-remote-write-histograms-written", histograms_written),
            ("x-prometheus-remote-write-written-samples", samples_written),
            ("x-prometheus-remote-write-written-histograms", histograms_written),
        ] {
            headers.insert(HeaderName::from_static(name), HeaderValue::from(value));
        }
        return Ok((StatusCode::NO_CONTENT, headers).into_response());
    }
    let request = proto::decode_write(&body)?;
    let mut all = Vec::new();
    for ts in request.timeseries {
        all.extend(ts.into_tmb_series()?);
    }
    server.write_series(all).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn otlp_metrics(State(server): State<Arc<Server>>, headers: HeaderMap, body: Bytes) -> Result<Response, Error> {
    let series = otlp::decode_request(&headers, &body)?;
    server.write_series(series).await?;
    let mut out_headers = HeaderMap::new();
    out_headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/x-protobuf"));
    Ok((StatusCode::OK, out_headers, otlp::encode_response(&otlp::ExportMetricsServiceResponse {})).into_response())
}

async fn read(State(server): State<Arc<Server>>, body: Bytes) -> Result<Response, Error> {
    let request = proto::decode_read(&body)?;
    let outcome = server.read(&request.queries).await?;
    let trace = &outcome.trace;
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/x-protobuf"));
    headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("snappy"));
    // The X-ray of this query, for a client that would rather read headers than `GET /-/queries`.
    let millis: [(&'static str, f64); 3] =
        [("x-tmb-total-ms", trace.total_ms), ("x-tmb-scan-ms", trace.scan_ms), ("x-tmb-encode-ms", trace.encode_ms)];
    for (name, value) in millis {
        headers.insert(HeaderName::from_static(name), HeaderValue::from_str(&format!("{value:.1}")).expect("ms"));
    }
    let counts: [(&'static str, u64); 3] =
        [("x-tmb-s3-gets", trace.s3_gets), ("x-tmb-s3-bytes", trace.s3_bytes), ("x-tmb-blocks", trace.blocks_scanned)];
    for (name, value) in counts {
        headers.insert(HeaderName::from_static(name), HeaderValue::from(value));
    }
    Ok((headers, outcome.body).into_response())
}

async fn ready(State(server): State<Arc<Server>>) -> String {
    format!("ready (prefix {})\n", server.cfg.prefix)
}

async fn flush(State(server): State<Arc<Server>>) -> Result<String, Error> {
    let flushed = server.flush().await?;
    if flushed.is_empty() {
        return Ok("nothing to flush\n".to_string());
    }
    let lines: Vec<String> = flushed
        .iter()
        .map(|entry| format!("flushed L0 block {} ({} samples)\n", entry.id, entry.num_samples))
        .collect();
    Ok(lines.concat())
}

async fn compact(State(server): State<Arc<Server>>) -> Result<String, Error> {
    // A manual compaction is worth doing with only two blocks per level; it drains L0→L1 and then
    // L1→L2 in the same call.
    let written = server.compact(Some(2)).await?;
    if written.is_empty() {
        return Ok("nothing to compact\n".to_string());
    }
    let lines: Vec<String> = written
        .iter()
        .map(|e| format!("compacted into L{} block {} ({} samples)\n", e.level, e.id, e.num_samples))
        .collect();
    Ok(lines.concat())
}

async fn stats(State(server): State<Arc<Server>>) -> Result<String, Error> {
    Ok(serde_json::to_string_pretty(&server.stats_json().await?)?)
}

async fn prometheus_metrics(State(server): State<Arc<Server>>) -> Result<Response, Error> {
    let body = server.metrics_text().await?;
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"));
    Ok((headers, body).into_response())
}

async fn queries(State(server): State<Arc<Server>>) -> Result<String, Error> {
    Ok(serde_json::to_string_pretty(&server.queries_json())?)
}

async fn queries_reset(State(server): State<Arc<Server>>) -> String {
    server.reset_queries();
    "reset\n".to_string()
}

// ---- PromQL HTTP API ------------------------------------------------------------------------

async fn query(State(server): State<Arc<Server>>, uri: Uri, body: Bytes) -> Response {
    server.stats.query_requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    match run_query(server.clone(), uri, body, false).await {
        Ok((json, trace)) => query_response(json, &trace),
        Err(e) => {
            server.stats.query_errors.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            promql_error(e)
        }
    }
}

async fn query_range(State(server): State<Arc<Server>>, uri: Uri, body: Bytes) -> Response {
    server.stats.query_requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    match run_query(server.clone(), uri, body, true).await {
        Ok((json, trace)) => query_response(json, &trace),
        Err(e) => {
            server.stats.query_errors.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            promql_error(e)
        }
    }
}

const DISCOVERY_WINDOW_NS: i64 = 600_000_000_000;

enum DiscoveryKind {
    Labels,
    LabelValues(String),
    Series,
}

async fn labels(State(server): State<Arc<Server>>, uri: Uri, body: Bytes) -> Response {
    discovery(server, uri, body, DiscoveryKind::Labels).await
}

async fn label_values(
    State(server): State<Arc<Server>>,
    axum::extract::Path(label_name): axum::extract::Path<String>,
    uri: Uri,
    body: Bytes,
) -> Response {
    discovery(server, uri, body, DiscoveryKind::LabelValues(label_name)).await
}

async fn series(State(server): State<Arc<Server>>, uri: Uri, body: Bytes) -> Response {
    discovery(server, uri, body, DiscoveryKind::Series).await
}

async fn discovery(server: Arc<Server>, uri: Uri, body: Bytes, kind: DiscoveryKind) -> Response {
    match run_discovery(server, uri, body, kind).await {
        Ok(json) => axum::Json(json).into_response(),
        Err(e) => promql_error(e),
    }
}

/// Wrap a PromQL JSON response with `x-tmb-*` timing headers from the query trace.
fn query_response(json: serde_json::Value, trace: &crate::metrics::QueryTrace) -> Response {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("x-tmb-total-ms", trace.total_ms),
        ("x-tmb-catalog-ms", trace.catalog_ms),
        ("x-tmb-scan-ms", trace.scan_ms),
        ("x-tmb-s3-io-ms", trace.s3_io_ms),
    ] {
        headers.insert(HeaderName::from_static(name), HeaderValue::from_str(&format!("{value:.1}")).expect("ms"));
    }
    for (name, value) in
        [("x-tmb-s3-gets", trace.s3_gets), ("x-tmb-s3-bytes", trace.s3_bytes), ("x-tmb-blocks", trace.blocks_scanned)]
    {
        headers.insert(HeaderName::from_static(name), HeaderValue::from(value));
    }
    (headers, axum::Json(json)).into_response()
}

fn promql_error(e: Error) -> Response {
    let status = match &e {
        Error::BadRequest(_) | Error::Promql(PromqlError::Parse(_) | PromqlError::Unsupported(_)) => {
            StatusCode::BAD_REQUEST
        }
        _ => {
            tracing::error!(error = ?e, "promql request failed");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    let body = serde_json::json!({
        "status": "error",
        "errorType": "bad_data",
        "error": e.to_string(),
    });
    (status, axum::Json(body)).into_response()
}

async fn run_query(
    server: Arc<Server>,
    uri: Uri,
    body: Bytes,
    range: bool,
) -> Result<(serde_json::Value, crate::metrics::QueryTrace), Error> {
    let mut params = HashMap::new();
    if let Some(q) = uri.query() {
        params.extend(parse_form(q));
    }
    if !body.is_empty() {
        params.extend(parse_form(&String::from_utf8_lossy(&body)));
    }
    let expr = params
        .remove("query")
        .filter(|q| !q.is_empty())
        .ok_or_else(|| Error::BadRequest("missing query parameter".into()))?;
    if range {
        let start_ns = parse_time(&required(&mut params, "start")?)?;
        let end_ns = parse_time(&required(&mut params, "end")?)?;
        let step_ns = parse_step(&required(&mut params, "step")?)?;
        let (series, trace) = server.promql_range(&expr, start_ns, end_ns, step_ns).await?;
        Ok((matrix_json(&series), trace))
    } else {
        let ts_ns = match params.remove("time") {
            Some(t) if !t.trim().is_empty() && t.trim() != "null" => parse_time(&t)?,
            _ => now_ns(),
        };
        let (series, trace) = server.promql_instant(&expr, ts_ns).await?;
        Ok((vector_json(&series), trace))
    }
}

fn required(params: &mut HashMap<String, String>, name: &str) -> Result<String, Error> {
    params
        .remove(name)
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| Error::BadRequest(format!("missing {name} parameter")))
}

async fn run_discovery(
    server: Arc<Server>,
    uri: Uri,
    body: Bytes,
    kind: DiscoveryKind,
) -> Result<serde_json::Value, Error> {
    let (start_ns, end_ns, selectors) = discovery_params(&uri, &body)?;
    let mut discovered = BTreeSet::new();
    if selectors.is_empty() {
        let query = CompiledQuery { matchers: Vec::new(), min_ts_ns: start_ns, max_ts_ns: end_ns };
        discovered.extend(server.discover(&query).await?);
    } else {
        for selector in selectors {
            let query = discovery_query(&selector, start_ns, end_ns)?;
            discovered.extend(server.discover(&query).await?);
        }
    }
    let data = match kind {
        DiscoveryKind::Labels => {
            let names: BTreeSet<String> =
                discovered.iter().flat_map(|labels| labels.iter().map(|(name, _)| name.clone())).collect();
            serde_json::to_value(names)?
        }
        DiscoveryKind::LabelValues(label_name) => {
            if label_name.is_empty() {
                return Err(Error::BadRequest("label name cannot be empty".into()));
            }
            let values: BTreeSet<String> = discovered
                .iter()
                .filter_map(|labels| {
                    labels.iter().find(|(name, _)| name == &label_name).map(|(_, value)| value.clone())
                })
                .collect();
            serde_json::to_value(values)?
        }
        DiscoveryKind::Series => serde_json::Value::Array(
            discovered
                .iter()
                .map(|labels| {
                    serde_json::Value::Object(
                        labels
                            .iter()
                            .map(|(name, value)| (name.clone(), serde_json::Value::String(value.clone())))
                            .collect(),
                    )
                })
                .collect(),
        ),
    };
    Ok(serde_json::json!({ "status": "success", "data": data }))
}

fn discovery_params(uri: &Uri, body: &Bytes) -> Result<(i64, i64, Vec<String>), Error> {
    let mut params = parse_form_multi(uri.query().unwrap_or(""));
    if !body.is_empty() {
        for (name, values) in parse_form_multi(&String::from_utf8_lossy(body)) {
            params.entry(name).or_default().extend(values);
        }
    }
    let end_ns = match last_param(&params, "end") {
        Some(value) if !value.trim().is_empty() => parse_time(value)?,
        _ => now_ns(),
    };
    let earliest_ns = end_ns.saturating_sub(DISCOVERY_WINDOW_NS);
    let start_ns = match last_param(&params, "start") {
        Some(value) if !value.trim().is_empty() => parse_time(value)?,
        _ => earliest_ns,
    }
    .max(earliest_ns);
    if start_ns > end_ns {
        return Err(Error::BadRequest("start must be before end".into()));
    }
    let selectors = params.get("match[]").or_else(|| params.get("match")).cloned().unwrap_or_default();
    Ok((start_ns, end_ns, selectors))
}

fn last_param<'a>(params: &'a HashMap<String, Vec<String>>, name: &str) -> Option<&'a str> {
    params.get(name)?.last().map(String::as_str)
}

fn discovery_query(selector: &str, start_ns: i64, end_ns: i64) -> Result<CompiledQuery, Error> {
    let matchers = tmb_promql::parse_selector(selector)?
        .into_iter()
        .map(|matcher| {
            let op = match matcher.op {
                SelectorMatchOp::Equal => MatcherType::Eq,
                SelectorMatchOp::NotEqual => MatcherType::Neq,
                SelectorMatchOp::Regex => MatcherType::Re,
                SelectorMatchOp::NotRegex => MatcherType::Nre,
            };
            Matcher::new(&matcher.name, op, &matcher.value)
        })
        .collect::<crate::Result<Vec<_>>>()?;
    Ok(CompiledQuery { matchers, min_ts_ns: start_ns, max_ts_ns: end_ns })
}

fn parse_form_multi(raw: &str) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        out.entry(percent_decode(name)).or_default().push(percent_decode(value));
    }
    out
}

fn vector_json(series: &[tmb_promql::PromSeries]) -> serde_json::Value {
    let result: Vec<serde_json::Value> = series
        .iter()
        .filter_map(|s| {
            let (ts, v) = *s.samples.last()?;
            Some(serde_json::json!({
                "metric": labels_json(&s.labels),
                "value": [ts_secs(ts), value_str(v)],
            }))
        })
        .collect();
    serde_json::json!({
        "status": "success",
        "data": { "resultType": "vector", "result": result },
    })
}

fn matrix_json(series: &[tmb_promql::PromSeries]) -> serde_json::Value {
    let result: Vec<serde_json::Value> = series
        .iter()
        .map(|s| {
            let values: Vec<serde_json::Value> =
                s.samples.iter().map(|&(ts, v)| serde_json::json!([ts_secs(ts), value_str(v)])).collect();
            serde_json::json!({ "metric": labels_json(&s.labels), "values": values })
        })
        .collect();
    serde_json::json!({
        "status": "success",
        "data": { "resultType": "matrix", "result": result },
    })
}

fn labels_json(labels: &BTreeMap<String, String>) -> serde_json::Value {
    serde_json::Value::Object(labels.iter().map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone()))).collect())
}

fn ts_secs(ns: i64) -> f64 {
    (ns / 1_000_000) as f64 / 1000.0
}

/// Prometheus's JSON sample encoding: finite floats, or the literal `NaN` / `+Inf` / `-Inf`.
fn value_str(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_infinite() {
        if v > 0.0 { "+Inf" } else { "-Inf" }.to_string()
    } else {
        format!("{v}")
    }
}

fn now_ns() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as i64)
}

/// `a=b&c=d` (query string or `application/x-www-form-urlencoded` body).
fn parse_form(raw: &str) -> HashMap<String, String> {
    raw.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(k), percent_decode(v))
        })
        .collect()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => match (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                (Some(hi), Some(lo)) => {
                    out.push(hi * 16 + lo);
                    i += 3;
                }
                _ => {
                    out.push(b'%');
                    i += 1;
                }
            },
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Prometheus accepts Unix seconds (float) or RFC 3339 timestamps.
fn parse_time(raw: &str) -> Result<i64, Error> {
    let s = raw.trim();
    if let Ok(secs) = s.parse::<f64>() {
        if secs.is_finite() {
            return Ok((secs * 1e9).round() as i64);
        }
    }
    parse_rfc3339(s).ok_or_else(|| Error::BadRequest(format!("invalid time {s:?}")))
}

fn parse_rfc3339(s: &str) -> Option<i64> {
    if s.len() < 20 || (s.as_bytes()[10] != b'T' && s.as_bytes()[10] != b't' && s.as_bytes()[10] != b' ') {
        return None;
    }
    let num = |a: usize, b: usize| s.get(a..b)?.parse::<i64>().ok();
    let (year, month, day) = (num(0, 4)?, num(5, 7)?, num(8, 10)?);
    let (hour, minute, second) = (num(11, 13)?, num(14, 16)?, num(17, 19)?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let mut i = 19;
    let mut nanos = 0i64;
    if s.as_bytes().get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while i < s.len() && s.as_bytes()[i].is_ascii_digit() {
            i += 1;
        }
        let frac = &s[start..i];
        if frac.is_empty() {
            return None;
        }
        let mut scale = 100_000_000i64;
        let mut value = 0i64;
        for digit in frac.bytes().take(9) {
            value += (digit - b'0') as i64 * scale;
            scale /= 10;
        }
        nanos = value;
    }
    let offset = match s.as_bytes().get(i)? {
        b'Z' | b'z' if i + 1 == s.len() => 0,
        sign @ (b'+' | b'-') if i + 6 == s.len() && s.as_bytes()[i + 3] == b':' => {
            let oh = num(i + 1, i + 3)?;
            let om = num(i + 4, i + 6)?;
            if oh > 23 || om > 59 {
                return None;
            }
            let seconds = oh * 3600 + om * 60;
            if *sign == b'+' {
                seconds
            } else {
                -seconds
            }
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + minute * 60 + second - offset;
    Some(secs * 1_000_000_000 + nanos)
}

/// Howard Hinnant's `days_from_civil`: days since 1970-01-01.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Prometheus `step`: float seconds or a duration string (`15s`, `1m`, `1h`, `500ms`, ...).
fn parse_step(raw: &str) -> Result<i64, Error> {
    let s = raw.trim();
    if let Ok(secs) = s.parse::<f64>() {
        if secs.is_finite() && secs > 0.0 {
            return Ok((secs * 1e9).round() as i64);
        }
    }
    let split = s.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(s.len());
    let (number, unit) = s.split_at(split);
    let value = number.parse::<f64>().map_err(|_| Error::BadRequest(format!("invalid step {s:?}")))?;
    let unit_ns = match unit.trim() {
        "ms" => 1_000_000.0,
        "s" => 1_000_000_000.0,
        "m" => 60.0 * 1e9,
        "h" => 3600.0 * 1e9,
        "d" => 86_400.0 * 1e9,
        "w" => 7.0 * 86_400.0 * 1e9,
        "y" => 365.0 * 86_400.0 * 1e9,
        _ => return Err(Error::BadRequest(format!("invalid step {s:?}"))),
    };
    let ns = value * unit_ns;
    if !ns.is_finite() || ns <= 0.0 {
        return Err(Error::BadRequest(format!("invalid step {s:?}")));
    }
    Ok(ns.round() as i64)
}
