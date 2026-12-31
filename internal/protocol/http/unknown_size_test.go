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

func TestFetcher_FileOfUnknownSizeIsCompleteAfterAPause(t *testing.T) {
	data := randomData(t, 1<<20)
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if r.Header.Get("Range") != "" {
			gohttp.ServeContent(w, r, "file.data", time.Time{}, bytes.NewReader(data))
			return
		}
		w.Header().Set("Accept-Ranges", "bytes")
		serveChunked(w, data)
	}))
	defer srv.Close()

	dir := t.TempDir()
	f := buildFetcher()
	defer f.Close()
	err := f.Resolve(&base.Request{URL: srv.URL}, &base.Options{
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
	for f.Progress().TotalDownloaded() < 64<<10 {
		time.Sleep(time.Millisecond)
	}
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
		t.Fatalf("the file holds %d bytes that differ from the source's %d", len(got), len(data))
	}
}

func TestFetcher_FileOfUnknownSizeCutOffIsNotReportedDone(t *testing.T) {
	data := randomData(t, 1<<20)
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		serveChunked(w, data[:256<<10])
		panic(gohttp.ErrAbortHandler)
	}))
	defer srv.Close()

	f := buildFetcher()
	defer f.Close()
	err := f.Resolve(&base.Request{URL: srv.URL}, &base.Options{
		Name:  "file.data",
		Path:  t.TempDir(),
		Extra: &http.OptsExtra{Connections: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	if err := f.Wait(); err == nil {
		t.Fatalf("a download cut off after %d of %d bytes was reported done", f.Progress().TotalDownloaded(), len(data))
	}
}
