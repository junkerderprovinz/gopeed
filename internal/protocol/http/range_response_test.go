package http

import (
	"bytes"
	"fmt"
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

// download fetches url over conns connections and returns what landed on disk.
func download(t *testing.T, url string, conns int, extra *http.ReqExtra) ([]byte, error) {
	t.Helper()
	dir := t.TempDir()
	f := buildFetcher()
	t.Cleanup(func() { f.Close() })
	req := &base.Request{URL: url}
	if extra != nil {
		req.Extra = extra
	}
	err := f.Resolve(req, &base.Options{
		Name:  "file.data",
		Path:  dir,
		Extra: &http.OptsExtra{Connections: conns},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			return nil, err
		}
	case <-time.After(time.Minute):
		t.Fatal("the download did not finish")
	}
	got, err := os.ReadFile(filepath.Join(dir, "file.data"))
	if err != nil {
		t.Fatal(err)
	}
	return got, nil
}

// serveWhole answers with all of data, a little at a time, so that a download
// is still going when its first range request comes.
func serveWhole(w gohttp.ResponseWriter, data []byte) {
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	for p := data; len(p) > 0; p = p[min(len(p), 64<<10):] {
		if _, err := w.Write(p[:min(len(p), 64<<10)]); err != nil {
			return
		}
		w.(gohttp.Flusher).Flush()
		time.Sleep(time.Millisecond)
	}
}

// serveChunked sends data without its length.
func serveChunked(w gohttp.ResponseWriter, data []byte) {
	for p := data; len(p) > 0; p = p[min(len(p), 16<<10):] {
		if _, err := w.Write(p[:min(len(p), 16<<10)]); err != nil {
			return
		}
		w.(gohttp.Flusher).Flush()
		time.Sleep(2 * time.Millisecond)
	}
}

func requestedRange(t *testing.T, r *gohttp.Request) (start, end int) {
	t.Helper()
	if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil {
		t.Errorf("range %q: %v", r.Header.Get("Range"), err)
	}
	return start, end
}

func TestFetcher_ServerIgnoringRangesIsReadWhole(t *testing.T) {
	data := randomData(t, 4<<20)
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		serveWhole(w, data)
	}))
	defer srv.Close()

	for _, conns := range []int{1, 4} {
		got, err := download(t, srv.URL, conns, nil)
		if err != nil {
			t.Fatalf("%d connections: %v", conns, err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("%d connections: the file differs from the source", conns)
		}
	}
}

// An expired link often answers with an error page and status 200.
func TestFetcher_PageInsteadOfARangeFailsTheDownload(t *testing.T) {
	data := randomData(t, 4<<20)
	var requests atomic.Int32
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if requests.Add(1) == 1 {
			serveWhole(w, data)
			return
		}
		w.Write([]byte("<html>This link has expired</html>"))
	}))
	defer srv.Close()

	if _, err := download(t, srv.URL, 1, nil); err == nil {
		t.Fatal("the page was written into the file and the download reported done")
	}
}

func TestFetcher_RangeAtTheWrongOffsetFailsTheDownload(t *testing.T) {
	data := randomData(t, 4<<20)
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if r.Header.Get("Range") == "" {
			serveWhole(w, data)
			return
		}
		start, end := requestedRange(t, r)
		start += 1024
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.WriteHeader(gohttp.StatusPartialContent)
		w.Write(data[start : end+1])
	}))
	defer srv.Close()

	if _, err := download(t, srv.URL, 1, nil); err == nil {
		t.Fatal("bytes from further in were written at the offset asked for and the download reported done")
	}
}

func TestFetcher_RangeOfAnotherFileFailsTheDownload(t *testing.T) {
	data := randomData(t, 4<<20)
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if r.Header.Get("Range") == "" {
			serveWhole(w, data)
			return
		}
		start, end := requestedRange(t, r)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, 2*len(data)))
		w.WriteHeader(gohttp.StatusPartialContent)
		w.Write(make([]byte, end-start+1))
	}))
	defer srv.Close()

	if _, err := download(t, srv.URL, 1, nil); err == nil {
		t.Fatal("a file of another size was mixed in and the download reported done")
	}
}

// A server may answer a range with less than was asked for.
func TestFetcher_ShorterRangeIsContinued(t *testing.T) {
	const most = 300 << 10
	data := randomData(t, 4<<20)
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if r.Header.Get("Range") == "" {
			serveWhole(w, data)
			return
		}
		start, end := requestedRange(t, r)
		end = min(end, start+most-1)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.WriteHeader(gohttp.StatusPartialContent)
		w.Write(data[start : end+1])
	}))
	defer srv.Close()

	for _, conns := range []int{1, 4} {
		got, err := download(t, srv.URL, conns, nil)
		if err != nil {
			t.Fatalf("%d connections: %v", conns, err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("%d connections: the file differs from the source", conns)
		}
	}
}

func TestFetcher_FileWithoutRangesCutOffStartsOver(t *testing.T) {
	data := randomData(t, 1<<20)
	for _, started := range []bool{false, true} {
		var requests atomic.Int32
		srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			if requests.Add(1) == 2 {
				w.Write(data[:len(data)/2])
				w.(gohttp.Flusher).Flush()
				panic(gohttp.ErrAbortHandler)
			}
			serveChunked(w, data)
		}))
		defer srv.Close()

		dir := t.TempDir()
		f := buildFetcher()
		defer f.Close()
		err := f.Resolve(&base.Request{URL: srv.URL}, &base.Options{
			Name:  "file.data",
			Path:  dir,
			Extra: &http.OptsExtra{Connections: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		if started {
			if err := f.Start(); err != nil {
				t.Fatal(err)
			}
			for f.Progress().TotalDownloaded() < 64<<10 {
				time.Sleep(time.Millisecond)
			}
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
			t.Errorf("paused after the start %t: the file holds %d bytes that differ from the source's %d", started, len(got), len(data))
		}
	}
}

// The response to the resolve can be a part of the file, from a server that
// always sends one or because the caller's headers ask for a range.
func TestFetcher_PartialResolveResponseIsNotTakenForTheWholeFile(t *testing.T) {
	data := randomData(t, 1<<20)
	for _, tt := range []struct {
		name       string
		start, end int
	}{
		{"from the start", 0, 99_999},
		{"from further in", 100_000, 199_999},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
				start, end := requestedRange(t, r)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
				w.WriteHeader(gohttp.StatusPartialContent)
				w.Write(data[start : end+1])
			}))
			defer srv.Close()

			for _, conns := range []int{1, 4} {
				got, err := download(t, srv.URL, conns, &http.ReqExtra{Header: map[string]string{
					"Range": fmt.Sprintf("bytes=%d-%d", tt.start, tt.end),
				}})
				if err != nil {
					t.Fatalf("%d connections: %v", conns, err)
				}
				if !bytes.Equal(got, data) {
					t.Fatalf("%d connections: got %d bytes that differ from the source's %d", conns, len(got), len(data))
				}
			}
		})
	}
}
