package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"prom-compliance/prombench"
)

const greptimeHTTP = "127.0.0.1:4000"

// Greptime manages one GreptimeDB standalone container on the shared S3 proxy.
type Greptime struct {
	name     string
	image    string
	dataDir  string
	cfgPath  string
	logPath  string
	proxyURL string
	proc     *prombench.Process
	client   *http.Client
}

func newGreptime(scratch, image, proxyURL string) *Greptime {
	return &Greptime{
		name:     "tmb-greptime",
		image:    image,
		dataDir:  filepath.Join(scratch, "greptime-data"),
		cfgPath:  filepath.Join(scratch, "greptime.toml"),
		logPath:  filepath.Join(scratch, "greptime.log"),
		proxyURL: proxyURL,
		client:   &http.Client{Timeout: 10 * time.Minute},
	}
}

// Config is the exact GreptimeDB standalone TOML, reprinted verbatim in the report.
func (g *Greptime) Config() string {
	return fmt.Sprintf(`[storage]
type = "S3"
bucket = "greptime-bench"
root = "bench"
endpoint = %q
region = "us-east-1"
access_key_id = "tmbadmin"
secret_access_key = "tmbsecret123"
enable_virtual_host_style = false
probe_on_startup = false
data_home = "/data/greptime"
# Object-store read cache (manifest files) disabled; keep the local dir to metadata/WAL only.
enable_read_cache = false
cache_path = "/data/greptime/cache"
cache_capacity = "0B"

[[region_engine]]
[region_engine.mito]
# GreptimeDB 1.4 forces enable_write_cache=true under object storage; keep its capacity at 0 so
# SST files are never cached on local disk and every data read comes from S3.
enable_write_cache = false
write_cache_size = "0B"
preload_index_cache = false
# In-memory data caches off (metadata caches stay on, like tmb-server's cached reader tails).
sst_meta_cache_size = "512MB"
manifest_cache_size = "256MB"
vector_cache_size = "0B"
page_cache_size = "0B"
selector_result_cache_size = "0B"
range_result_cache_size = "0B"
prefilter_result_cache_size = "0B"

[region_engine.mito.index]
content_cache_size = "0B"
result_cache_size = "0B"

[query]
# GreptimeDB v1.4.0-beta.1's default SQL-translation PromQL path drops series once a selector
# matches a few hundred series; the native PromQL execution path returns all of them and matches
# Prometheus label semantics (including dropping __name__ on range functions).
experimental_native_promql = true

[promql_rollup_cache]
enable = false

[logging]
enable_file_logging = false
`, g.proxyURL)
}

// WriteConfig writes the config file so the exact bytes are on disk for the run.
func (g *Greptime) WriteConfig() error {
	if err := os.MkdirAll(g.dataDir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(g.cfgPath, []byte(g.Config()), 0o600)
}

// Start launches the container and waits until the HTTP + SQL API answer.
func (g *Greptime) Start(ctx context.Context) error {
	if err := g.WriteConfig(); err != nil {
		return err
	}
	_ = exec.Command("podman", "rm", "-f", g.name).Run()
	logFile, err := os.OpenFile(g.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	args := []string{
		"run", "--rm", "--name", g.name,
		"--network", "host", "--userns=keep-id", "--security-opt", "label=disable",
		"-v", g.dataDir + ":/data",
		"-v", g.cfgPath + ":/cfg.toml:ro",
		g.image,
		"standalone", "start", "--config-file", "/cfg.toml", "--strict",
		"--http-addr", greptimeHTTP, "--grpc-bind-addr", "127.0.0.1:4001",
		"--mysql-addr", "127.0.0.1:4002", "--postgres-addr", "127.0.0.1:4003",
		"--log-level", "info",
	}
	proc, err := prombench.StartProcess(ctx, ".", logFile, "podman", args...)
	if err != nil {
		return fmt.Errorf("start greptime: %w", err)
	}
	g.proc = proc
	deadline := time.Now().Add(90 * time.Second)
	for {
		if g.health(ctx) == nil {
			if _, err := g.tables(); err == nil {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("greptime not ready after 90s (see %s)", g.logPath)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-proc.Exited():
			return fmt.Errorf("greptime exited before becoming ready (see %s)", g.logPath)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Stop removes the container and waits for its podman process to exit.
func (g *Greptime) Stop() {
	if g.proc != nil {
		_ = exec.Command("podman", "rm", "-f", g.name).Run()
		select {
		case <-g.proc.Exited():
		case <-time.After(10 * time.Second):
			g.proc.Stop()
		}
		g.proc = nil
	} else {
		_ = exec.Command("podman", "rm", "-f", g.name).Run()
	}
}

// ClearLocalCache removes local cache/staging directories while keeping the metadata/WAL dir
// GreptimeDB needs to know which S3 regions and tables exist across a cold restart.
func (g *Greptime) ClearLocalCache() error {
	for _, sub := range []string{"greptime/cache", "greptime/tmp", "greptime/index_intermediate", "greptime/copy"} {
		if err := os.RemoveAll(filepath.Join(g.dataDir, sub)); err != nil {
			return err
		}
	}
	return nil
}

func (g *Greptime) health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+greptimeHTTP+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health %d", resp.StatusCode)
	}
	return nil
}

func (g *Greptime) writeURL() string {
	return "http://" + greptimeHTTP + "/v1/prometheus/write?db=public"
}

type sqlResponse struct {
	Output []struct {
		Records struct {
			Rows [][]any `json:"rows"`
		} `json:"records"`
	} `json:"output"`
	Code  int    `json:"code"`
	Error string `json:"error"`
}

func (g *Greptime) sql(ctx context.Context, query string) ([][]any, error) {
	u := "http://" + greptimeHTTP + "/v1/sql?db=public&sql=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var out sqlResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("sql %q: HTTP %d: %s", query, resp.StatusCode, raw)
	}
	if out.Error != "" || resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("sql %q: %s (code %d)", query, out.Error, out.Code)
	}
	if len(out.Output) == 0 {
		return nil, nil
	}
	return out.Output[0].Records.Rows, nil
}

func (g *Greptime) tables() ([]string, error) {
	rows, err := g.sql(context.Background(), "SHOW TABLES")
	if err != nil {
		return nil, err
	}
	var out []string
	for _, row := range rows {
		if len(row) > 0 {
			if name, ok := row[0].(string); ok {
				out = append(out, name)
			}
		}
	}
	return out, nil
}

// adminTables runs an ADMIN function over every visible table (double-quoting each name, because
// the ADMIN argument parser lowercases unquoted identifiers and Prometheus metric names keep case).
func (g *Greptime) adminTables(ctx context.Context, fn string) error {
	tables, err := g.tables()
	if err != nil {
		return err
	}
	quoted := func(t string) string {
		return `"` + strings.ReplaceAll(strings.ReplaceAll(t, `"`, `""`), "'", "''") + `"`
	}
	for _, t := range tables {
		if _, err := g.sql(ctx, fmt.Sprintf("ADMIN %s('%s')", fn, quoted(t))); err != nil {
			return err
		}
	}
	return nil
}

// FlushTables flushes every table synchronously to S3.
func (g *Greptime) FlushTables(ctx context.Context) error {
	return g.adminTables(ctx, "FLUSH_TABLE")
}

// CompactTables schedules compaction of every table; it returns once GreptimeDB logs that its
// background compaction finished (or confirmed there was nothing to compact).
func (g *Greptime) CompactTables(ctx context.Context) error {
	prevLog, _ := os.Stat(g.logPath)
	var prevSize int64
	if prevLog != nil {
		prevSize = prevLog.Size()
	}
	if err := g.adminTables(ctx, "COMPACT_TABLE"); err != nil {
		return err
	}
	return g.waitCompactionQuiet(prevSize, 30*time.Second)
}

// remoteWriteTarget is the GreptimeDB Prometheus remote write endpoint.
func (g *Greptime) remoteWriteTarget() *httpTarget {
	return &httpTarget{url: g.writeURL(), client: g.client}
}

func (g *Greptime) promQuery(ctx context.Context, expr string, atMs int64) ([]byte, error) {
	q := url.Values{}
	q.Set("db", "public")
	q.Set("query", expr)
	q.Set("time", strconv.FormatFloat(float64(atMs)/1000.0, 'f', 3, 64))
	return g.getJSON(ctx, "http://"+greptimeHTTP+"/v1/prometheus/api/v1/query?"+q.Encode())
}

func (g *Greptime) promQueryRange(ctx context.Context, expr string, startMs, endMs, stepMs int64) ([]byte, error) {
	q := url.Values{}
	q.Set("db", "public")
	q.Set("query", expr)
	q.Set("start", strconv.FormatFloat(float64(startMs)/1000.0, 'f', 3, 64))
	q.Set("end", strconv.FormatFloat(float64(endMs)/1000.0, 'f', 3, 64))
	q.Set("step", strconv.FormatFloat(float64(stepMs)/1000.0, 'f', 3, 64))
	return g.getJSON(ctx, "http://"+greptimeHTTP+"/v1/prometheus/api/v1/query_range?"+q.Encode())
}

func (g *Greptime) getJSON(ctx context.Context, u string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return raw, fmt.Errorf("HTTP %d: %s", resp.StatusCode, raw)
	}
	return raw, nil
}
