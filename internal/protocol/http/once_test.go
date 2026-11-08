package http

import (
	"bytes"
	gohttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GopeedLab/gopeed/pkg/base"
	"github.com/GopeedLab/gopeed/pkg/protocol/http"
)

// A free hoster's link can answer a single request and turn away every later
// one with 410, while it advertises ranges like any other.
func TestFetcher_LinkAnsweringOnceIsDownloadedWithTheResolveResponse(t *testing.T) {
	data := randomData(t, 1<<20)
	var requests atomic.Int32
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if requests.Add(1) > 1 {
			w.WriteHeader(gohttp.StatusGone)
			return
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		for p := data; len(p) > 0; p = p[min(len(p), 32<<10):] {
			w.Write(p[:min(len(p), 32<<10)])
			w.(gohttp.Flusher).Flush()
			time.Sleep(5 * time.Millisecond)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	f := buildFetcher()
	err := f.Resolve(&base.Request{
		URL:   srv.URL + "/once.data",
		Extra: &http.ReqExtra{Once: true},
	}, &base.Options{
		Name:  "once.data",
		Path:  dir,
		Extra: &http.OptsExtra{Connections: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Some of the file arrives before Start, as it does while the caller
	// settles the name.
	time.Sleep(50 * time.Millisecond)
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	if err := f.Wait(); err != nil {
		t.Fatalf("the download failed after %d requests: %v", requests.Load(), err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "once.data"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("the file differs from the source")
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("the link was asked %d times, want once", n)
	}
}
