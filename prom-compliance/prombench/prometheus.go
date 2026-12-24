// Package prombench launches the stack the compliance suite and the churn benchmark share:
// the release `tmb-server`, stock Prometheus processes around it, and the local S3 bucket.
package prombench

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/compliance"
)

// PrometheusReleaseURL is the stock Prometheus every process here runs: the same release the
// upstream `prometheus{}` compliance target downloads.
const PrometheusReleaseURL = "https://github.com/prometheus/prometheus/releases/download/v3.13.5/prometheus-3.13.5.{{.OS}}-{{.Arch}}.tar.gz"

// PrometheusBinary returns $PROMETHEUS_COMPLIANCE_PROMQL_BINARY, else downloads the release into
// this module's ./bin/ (skipped once the file is there), whichever directory the caller runs in.
func PrometheusBinary() (string, error) {
	if b := os.Getenv("PROMETHEUS_COMPLIANCE_PROMQL_BINARY"); b != "" {
		return b, nil
	}
	// compliance.DownloadBinary writes to ./bin of the working directory: pin that to the module so
	// the compliance suite and the churn benchmark share one download.
	_, source, _, _ := runtime.Caller(0)
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	defer os.Chdir(cwd)
	if err := os.Chdir(filepath.Dir(filepath.Dir(source))); err != nil {
		return "", err
	}
	return compliance.DownloadBinary(PrometheusReleaseURL, "prometheus")
}

// WaitHTTPReady polls a Prometheus `/-/ready` until it answers 200.
func WaitHTTPReady(ctx context.Context, url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 2 * time.Second}
	for {
		resp, err := client.Get(url) //nolint:gosec // local readiness probe
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s not ready after %s: %v", url, timeout, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// ReferenceScrapeConfig is the stock Prometheus scrape config the suite's reference target runs:
// honour the exposition's own timestamps and labels, and keep native histograms.
func ReferenceScrapeConfig(scrapeInterval time.Duration, jobName, hostPort string) string {
	interval := scrapeInterval.String()
	return fmt.Sprintf(`global:
  scrape_interval: %s

scrape_configs:
  - job_name: %q
    scrape_interval: %s
    honor_labels: true
    honor_timestamps: true
    scrape_native_histograms: true
    scrape_protocols:
      - PrometheusProto
      - OpenMetricsText1.0.0
      - PrometheusText0.0.4
    static_configs:
      - targets: [%q]
`, interval, jobName, interval, hostPort)
}

// QueryConfig is the read half: zero scrape configs, so the local TSDB stays empty and every
// query has to travel through `remote_read` to tmb-server and the `.tmb` blocks on S3.
func QueryConfig(readURL string) string {
	return fmt.Sprintf(`global:
  scrape_interval: 1m

remote_read:
  - url: %q
    read_recent: true
`, readURL)
}

// Process is a child process in its own process group, killed with that group when ctx is done.
type Process struct {
	cmd    *exec.Cmd
	done   chan error
	exited chan struct{}
	once   sync.Once
}

// StartProcess runs prog until it exits or ctx is cancelled.
func StartProcess(ctx context.Context, dir string, out io.Writer, prog string, args ...string) (*Process, error) {
	cmd := exec.Command(prog, args...)
	cmd.Dir = dir
	// Its own group, so the shutdown signal reaches anything the process spawned.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if out == nil {
		out = io.Discard
		if os.Getenv("DEBUG") != "" {
			out = os.Stderr
		}
	}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &Process{cmd: cmd, done: make(chan error, 1), exited: make(chan struct{})}
	go func() {
		p.done <- cmd.Wait()
		close(p.exited)
	}()
	go func() {
		select {
		case <-ctx.Done():
			p.Stop()
		case <-p.exited:
		}
	}()
	return p, nil
}

// Wait blocks until the process exits.
func (p *Process) Wait() error { return <-p.done }

// PID is the OS process id, for `/proc` accounting of what the process itself costs.
func (p *Process) PID() int {
	if p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

// Exited is closed once the process has exited.
func (p *Process) Exited() <-chan struct{} { return p.exited }

// Stop SIGTERMs the process group, SIGKILLs it after 5s, and returns once it is gone. Targets
// must call it before returning: the test binary exits with its last goroutine, so a child left
// to a background goroutine would outlive the test.
func (p *Process) Stop() {
	p.once.Do(func() {
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGTERM)
		select {
		case <-p.exited:
		case <-time.After(5 * time.Second):
			_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		}
	})
	<-p.exited
}

// Kill SIGKILLs the process itself, the way a crash does: no chance to flush.
func (p *Process) Kill() error { return p.cmd.Process.Kill() }

// FreePort reserves and releases an ephemeral local port, returning "127.0.0.1:<port>".
func FreePort() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := l.Addr().String()
	return addr, l.Close()
}

// StartPrometheus writes config into dir and runs Prometheus on it until ctx is done.
func StartPrometheus(ctx context.Context, dir, binary, name, config, listen string) (*Process, error) {
	configFile := filepath.Join(dir, name+".yml")
	if err := os.WriteFile(configFile, []byte(config), 0o600); err != nil {
		return nil, err
	}
	tsdbDir := filepath.Join(dir, "tsdb-"+name)
	args := []string{
		"--web.listen-address=" + listen,
		"--storage.tsdb.path=" + tsdbDir,
		"--config.file=" + configFile,
		"--log.level=error",
	}
	if os.Getenv("DEBUG") != "" {
		fmt.Fprintf(os.Stderr, "== %s config ==\n%s\n", name, config)
		args[len(args)-1] = "--log.level=info"
	}
	return StartProcess(ctx, dir, nil, binary, args...)
}
