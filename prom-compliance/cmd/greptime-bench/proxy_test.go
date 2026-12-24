package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestS3ProxyCountsAndClassifies(t *testing.T) {
	var seenHost string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHost = r.Host
		switch {
		case r.Method == http.MethodHead:
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		case r.URL.Query().Has("list-type"):
			_, _ = w.Write([]byte(`{"Contents":[]}`))
		default:
			_, _ = w.Write(bytes.Repeat([]byte("x"), 2048))
		}
	}))
	defer backend.Close()
	target, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := newS3Proxy(target)
	front := httptest.NewServer(proxy)
	defer front.Close()

	do := func(method, path string, body []byte) {
		t.Helper()
		req, err := http.NewRequest(method, front.URL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: status %d", method, path, resp.StatusCode)
		}
	}
	do("GET", "/bucket/key?part=1", nil)
	do("HEAD", "/bucket/key", nil)
	do("GET", "/bucket?list-type=2&prefix=x", nil)
	do("PUT", "/bucket/key", bytes.Repeat([]byte("y"), 512))

	stats := proxy.stats()
	if stats.Gets != 1 || stats.Heads != 1 || stats.Lists != 1 || stats.Puts != 1 {
		t.Fatalf("unexpected op counts: %+v", stats)
	}
	listBytes := len(`{"Contents":[]}`)
	if stats.BytesRead != uint64(2048+listBytes) {
		t.Fatalf("bytes read = %d, want %d", stats.BytesRead, 2048+listBytes)
	}
	if stats.BytesWritten != 512 {
		t.Fatalf("bytes written = %d, want 512", stats.BytesWritten)
	}
	if want := front.Listener.Addr().String(); seenHost != want {
		t.Fatalf("backend saw Host %q, want original %q", seenHost, want)
	}

	// Regional profile: >= TTFB and throttles the response stream.
	if err := proxy.setProfile("regional"); err != nil {
		t.Fatal(err)
	}
	proxy.reset()
	start := time.Now()
	do("GET", "/bucket/key", nil)
	elapsed := time.Since(start)
	if elapsed < 25*time.Millisecond {
		t.Fatalf("regional GET took %s, want at least 25ms TTFB", elapsed)
	}
	if proxy.stats().BytesRead != 2048 {
		t.Fatalf("regional bytes read = %d", proxy.stats().BytesRead)
	}
}
