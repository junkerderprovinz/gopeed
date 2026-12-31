package http

import (
	"bytes"
	gohttp "net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GopeedLab/gopeed/pkg/base"
	"github.com/GopeedLab/gopeed/pkg/protocol/http"
)

// headerLog serves data and keeps the headers of every request.
type headerLog struct {
	data []byte
	mu   sync.Mutex
	seen []gohttp.Header
}

func (l *headerLog) ServeHTTP(w gohttp.ResponseWriter, r *gohttp.Request) {
	l.mu.Lock()
	l.seen = append(l.seen, r.Header.Clone())
	l.mu.Unlock()
	gohttp.ServeContent(w, r, "file.data", time.Time{}, bytes.NewReader(l.data))
}

// fetchRedirected downloads a link on localhost that redirects to target and
// returns the headers target was sent.
func fetchRedirected(t *testing.T, log *headerLog, target string) []gohttp.Header {
	t.Helper()
	origin := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if r.Header.Get("X-Api-Key") != "secret" {
			t.Errorf("the link's own server got X-Api-Key %q", r.Header.Get("X-Api-Key"))
		}
		gohttp.Redirect(w, r, target, gohttp.StatusFound)
	}))
	defer origin.Close()

	dir := t.TempDir()
	f := buildFetcher()
	err := f.Resolve(&base.Request{
		URL: strings.Replace(origin.URL, "127.0.0.1", "localhost", 1),
		Extra: &http.ReqExtra{Header: map[string]string{
			"X-Api-Key":  "secret",
			"Cookie":     "session=secret",
			"User-Agent": "agent",
			"Referer":    "https://page.example/",
		}},
	}, &base.Options{
		Name:  "file.data",
		Path:  dir,
		Extra: &http.OptsExtra{Connections: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	if err := f.Wait(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "file.data"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, log.data) {
		t.Fatal("the file differs from what the server holds")
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	return log.seen
}

func TestFetcher_RedirectToAnotherHostLeavesTheHeadersBehind(t *testing.T) {
	log := &headerLog{data: randomData(t, 8<<20)}
	target := httptest.NewServer(log)
	defer target.Close()

	seen := fetchRedirected(t, log, target.URL)
	ranged := 0
	for _, h := range seen {
		if h.Get("Range") != "" {
			ranged++
		}
		for _, name := range []string{"X-Api-Key", "Cookie"} {
			if v := h.Get(name); v != "" {
				t.Errorf("the other host got %s: %s", name, v)
			}
		}
		if h.Get("User-Agent") != "agent" || h.Get("Referer") != "https://page.example/" {
			t.Errorf("the other host got agent %q and referer %q", h.Get("User-Agent"), h.Get("Referer"))
		}
	}
	if ranged == 0 {
		t.Error("no connection asked the other host for a range")
	}
}

func TestFetcher_RedirectOnTheSameHostKeepsTheHeaders(t *testing.T) {
	log := &headerLog{data: randomData(t, 8<<20)}
	target := httptest.NewServer(log)
	defer target.Close()

	seen := fetchRedirected(t, log, strings.Replace(target.URL, "127.0.0.1", "localhost", 1))
	for _, h := range seen {
		if h.Get("X-Api-Key") != "secret" || h.Get("Cookie") != "session=secret" {
			t.Errorf("the same host got X-Api-Key %q and Cookie %q", h.Get("X-Api-Key"), h.Get("Cookie"))
		}
	}
}

func TestKeepsHeaders(t *testing.T) {
	tests := []struct {
		link, to string
		want     bool
	}{
		{"https://example.com/a", "https://example.com/b", true},
		{"https://example.com/a", "https://EXAMPLE.com:8443/b", true},
		{"https://example.com/a", "https://dl.example.com/b", true},
		{"http://example.com/a", "https://example.com/a", true},
		{"https://example.com/a", "http://example.com/a", false},
		{"https://dl.example.com/a", "https://example.com/b", false},
		{"https://example.com/a", "https://badexample.com/b", false},
		{"https://example.com/a", "https://example.com.evil.test/b", false},
		{"http://0.0.1/a", "http://127.0.0.1/a", false},
		{"http://[::1]/a", "http://[::1]:81/a", true},
		{"https://bücher.example/a", "https://xn--bcher-kva.example/b", true},
		{"https://mail.example/a", "https://ma\u0130l.example/b", false},
	}
	for _, tt := range tests {
		link, err := url.Parse(tt.link)
		if err != nil {
			t.Fatal(err)
		}
		to, err := url.Parse(tt.to)
		if err != nil {
			t.Fatal(err)
		}
		if got := keepsHeaders(link, to); got != tt.want {
			t.Errorf("keepsHeaders(%s, %s) = %v, want %v", tt.link, tt.to, got, tt.want)
		}
	}
}
