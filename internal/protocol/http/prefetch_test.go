package http

import (
	"bytes"
	gohttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/GopeedLab/gopeed/pkg/base"
	"github.com/GopeedLab/gopeed/pkg/protocol/http"
)

// resolved is a fetcher that has resolved url and read ahead at least n bytes.
func resolved(t *testing.T, url, dir string, n int64) *Fetcher {
	t.Helper()
	f := buildFetcher()
	t.Cleanup(func() { f.Close() })
	err := f.Resolve(&base.Request{URL: url}, &base.Options{
		Name:  "file.data",
		Path:  dir,
		Extra: &http.OptsExtra{Connections: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for f.prefetchSize.Load() < n {
		if time.Now().After(deadline) {
			t.Fatalf("read ahead %d bytes, want %d", f.prefetchSize.Load(), n)
		}
		time.Sleep(time.Millisecond)
	}
	return f
}

func TestFetcher_PauseBeforeTheStartKeepsNoPrefetchProgress(t *testing.T) {
	data := randomData(t, 4<<20)
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		gohttp.ServeContent(w, r, "file.data", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()

	dir := t.TempDir()
	f := resolved(t, srv.URL, dir, 1<<20)
	if err := f.Pause(); err != nil {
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
	if !bytes.Equal(got, data) {
		t.Fatal("the file differs from the source")
	}
}

func TestFetcher_PauseInterruptsAStalledPrefetch(t *testing.T) {
	stop := make(chan struct{})
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", "1048576")
		w.Write(make([]byte, 64<<10))
		w.(gohttp.Flusher).Flush()
		select {
		case <-stop:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(stop)

	f := resolved(t, srv.URL, t.TempDir(), 64<<10)
	started := time.Now()
	if err := f.Pause(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(started); took > 2*time.Second {
		t.Fatalf("Pause() waited %v for a server that sends nothing", took)
	}
}
