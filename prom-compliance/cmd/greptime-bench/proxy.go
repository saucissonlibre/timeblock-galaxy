package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// s3Profile is one simulated S3 bucket: TTFB per request plus a per-stream bandwidth cap.
type s3Profile struct {
	name        string
	ttfb        time.Duration
	bytesPerSec float64
}

var (
	profileLocal    = s3Profile{"local", 0, 0}
	profileRegional = s3Profile{"regional", 25 * time.Millisecond, 100 << 20}
)

// S3Proxy sits transparently in front of versitygw, forwarding every request with the original
// Host header (so AWS SigV4 stays valid) while counting wire-level S3 operations and bytes and
// applying the selected latency profile. Each request runs in its own HTTP goroutine, so the
// simulated delay overlaps across concurrent requests with no locks.
type S3Proxy struct {
	target     *url.URL
	client     *http.Client
	profileIdx atomic.Int32

	gets         atomic.Uint64
	heads        atomic.Uint64
	lists        atomic.Uint64
	puts         atomic.Uint64
	deletes      atomic.Uint64
	bytesRead    atomic.Uint64
	bytesWritten atomic.Uint64
}

// ProxyStats is the JSON of `GET /__stats`.
type ProxyStats struct {
	Gets         uint64 `json:"gets"`
	Heads        uint64 `json:"heads"`
	Lists        uint64 `json:"lists"`
	Puts         uint64 `json:"puts"`
	Deletes      uint64 `json:"deletes"`
	BytesRead    uint64 `json:"bytes_read"`
	BytesWritten uint64 `json:"bytes_written"`
	Profile      string `json:"profile"`
}

func newS3Proxy(target *url.URL) *S3Proxy {
	transport := &http.Transport{
		Proxy:                 nil, // never route the local S3 proxy through an env proxy
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   512,
		MaxConnsPerHost:       0,
		IdleConnTimeout:       90 * time.Second,
		DisableCompression:    true,
		ResponseHeaderTimeout: 10 * time.Minute,
	}
	return &S3Proxy{
		target: target,
		client: &http.Client{Transport: transport, Timeout: 30 * time.Minute},
	}
}

func (p *S3Proxy) profile() s3Profile {
	if p.profileIdx.Load() == 1 {
		return profileRegional
	}
	return profileLocal
}

func (p *S3Proxy) setProfile(name string) error {
	switch name {
	case "local":
		p.profileIdx.Store(0)
	case "regional":
		p.profileIdx.Store(1)
	default:
		return fmt.Errorf("unknown S3 profile %q", name)
	}
	return nil
}

func (p *S3Proxy) reset() {
	p.gets.Store(0)
	p.heads.Store(0)
	p.lists.Store(0)
	p.puts.Store(0)
	p.deletes.Store(0)
	p.bytesRead.Store(0)
	p.bytesWritten.Store(0)
}

func (p *S3Proxy) stats() ProxyStats {
	return ProxyStats{
		Gets:         p.gets.Load(),
		Heads:        p.heads.Load(),
		Lists:        p.lists.Load(),
		Puts:         p.puts.Load(),
		Deletes:      p.deletes.Load(),
		BytesRead:    p.bytesRead.Load(),
		BytesWritten: p.bytesWritten.Load(),
		Profile:      p.profile().name,
	}
}

type s3Op int

const (
	opGet s3Op = iota
	opHead
	opList
	opPut
	opDelete
)

func classify(r *http.Request) s3Op {
	switch r.Method {
	case http.MethodHead:
		return opHead
	case http.MethodGet:
		q := r.URL.Query()
		path := strings.Trim(r.URL.Path, "/")
		if q.Has("list-type") || strings.Contains(path, "/") == false {
			return opList
		}
		if q.Has("prefix") || q.Has("delimiter") || q.Has("marker") || q.Has("continuation-token") {
			return opList
		}
		return opGet
	case http.MethodPut:
		return opPut
	case http.MethodPost:
		if r.URL.Query().Has("delete") {
			return opDelete
		}
		return opPut
	case http.MethodDelete:
		return opDelete
	default:
		return opGet
	}
}

func (p *S3Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/__") {
		p.control(w, r)
		return
	}
	op := classify(r)
	switch op {
	case opGet:
		p.gets.Add(1)
	case opHead:
		p.heads.Add(1)
	case opList:
		p.lists.Add(1)
	case opPut:
		p.puts.Add(1)
	case opDelete:
		p.deletes.Add(1)
	}
	prof := p.profile()
	start := time.Now()

	targetURL := *r.URL
	targetURL.Scheme = p.target.Scheme
	targetURL.Host = p.target.Host
	var body io.ReadCloser
	if r.Body != nil && r.ContentLength != 0 {
		body = &countingReadCloser{r: r.Body, counter: &p.bytesWritten}
	}
	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL.String(), body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	outReq.Host = r.Host // SigV4 signs the Host the client sent; versitygw must see the same one.
	outReq.Header = r.Header.Clone()
	outReq.ContentLength = r.ContentLength
	outReq.TransferEncoding = r.TransferEncoding
	if prof.ttfb > 0 {
		time.Sleep(prof.ttfb)
	}
	resp, err := p.client.Do(outReq)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for k, values := range resp.Header {
		if isHopHeader(k) {
			continue
		}
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	if op == opGet || op == opList {
		// Stream the response at the profile's per-stream bandwidth, counting bytes on the wire.
		buf := make([]byte, 64<<10)
		var total int64
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				if prof.bytesPerSec > 0 {
					target := start.Add(prof.ttfb + time.Duration(float64(total+int64(n))/prof.bytesPerSec*float64(time.Second)))
					if d := time.Until(target); d > 0 {
						time.Sleep(d)
					}
				}
				if _, writeErr := w.Write(buf[:n]); writeErr != nil {
					break
				}
				total += int64(n)
			}
			if readErr != nil {
				break
			}
		}
		p.bytesRead.Add(uint64(total))
		return
	}
	// PUT/DELETE/POST responses (e.g. the XML body of S3 batch delete) must reach the client too.
	n, _ := io.Copy(w, resp.Body)
	if n > 0 {
		p.bytesRead.Add(uint64(n))
	}
}

func (p *S3Proxy) control(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/__stats":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(p.stats())
	case "/__reset":
		p.reset()
		w.WriteHeader(http.StatusNoContent)
	case "/__profile":
		name := r.URL.Query().Get("name")
		if err := p.setProfile(name); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(p.stats())
	default:
		http.NotFound(w, r)
	}
}

type countingReadCloser struct {
	r       io.ReadCloser
	counter *atomic.Uint64
}

func (c *countingReadCloser) Read(buf []byte) (int, error) {
	n, err := c.r.Read(buf)
	if n > 0 {
		c.counter.Add(uint64(n))
	}
	return n, err
}

func (c *countingReadCloser) Close() error { return c.r.Close() }

func isHopHeader(name string) bool {
	switch http.CanonicalHeaderKey(name) {
	case "Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Te", "Trailer", "Transfer-Encoding", "Upgrade":
		return true
	}
	return false
}
