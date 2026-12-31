package http

import (
	"bytes"
	"context"
	"errors"
	"io"
	gohttp "net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestTimeoutReader_Read(t *testing.T) {
	data := []byte("Hello, World!")
	reader := bytes.NewReader(data)
	timeoutReader := NewTimeoutReader(reader, 1*time.Second, func() {})

	buf := make([]byte, len(data))
	n, err := timeoutReader.Read(buf)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if n != len(data) {
		t.Fatalf("expected to read %d bytes, read %d", len(data), n)
	}
	if !bytes.Equal(buf, data) {
		t.Fatalf("expected %s, got %s", data, buf)
	}
}

func TestTimeoutReader_ReadTimeout(t *testing.T) {
	reader := &slowReader{delay: 2 * time.Second}
	timeoutReader := NewTimeoutReader(reader, 1*time.Second, func() {})

	buf := make([]byte, 8192)
	_, err := timeoutReader.Read(buf)
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected %v, got %v", context.DeadlineExceeded, err)
	}
}

type slowReader struct {
	delay time.Duration
}

func (sr *slowReader) Read(p []byte) (n int, err error) {
	time.Sleep(sr.delay)
	return 0, io.EOF
}

func TestTimeoutReader_TimeBetweenReadsDoesNotCount(t *testing.T) {
	var cancelled atomic.Bool
	reader := NewTimeoutReader(bytes.NewReader([]byte("abcdef")), 50*time.Millisecond, func() { cancelled.Store(true) })
	buf := make([]byte, 3)
	for range 2 {
		if _, err := reader.Read(buf); err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if cancelled.Load() {
		t.Fatal("the request was cancelled between two reads")
	}
}

// lateWriter blocks until it is cancelled and still writes into p after that.
type lateWriter struct {
	cancelled chan struct{}
	returned  atomic.Bool
}

func (r *lateWriter) Read(p []byte) (int, error) {
	<-r.cancelled
	time.Sleep(20 * time.Millisecond)
	p[0] = 'x'
	r.returned.Store(true)
	return 0, context.Canceled
}

func TestTimeoutReader_TimedOutReadLeavesNothingWritingToTheBuffer(t *testing.T) {
	late := &lateWriter{cancelled: make(chan struct{})}
	reader := NewTimeoutReader(late, 50*time.Millisecond, func() { close(late.cancelled) })
	buf := make([]byte, 8)
	if _, err := reader.Read(buf); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Read() error = %v, want %v", err, context.DeadlineExceeded)
	}
	if !late.returned.Load() {
		t.Fatal("Read() returned while the read below it could still write into the buffer")
	}
	if _, err := reader.Read(buf); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the read after the timeout: error = %v, want %v", err, context.DeadlineExceeded)
	}
}

func TestTimeoutReader_StalledBodyTimesOut(t *testing.T) {
	srv := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		w.Header().Set("Content-Length", "1048576")
		w.Write(make([]byte, 1024))
		w.(gohttp.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := gohttp.NewRequestWithContext(ctx, gohttp.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := gohttp.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(NewTimeoutReader(resp.Body, 200*time.Millisecond, cancel))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want %v", err, context.DeadlineExceeded)
	}
	if len(got) != 1024 {
		t.Fatalf("got %d bytes, want the 1024 sent before the stall", len(got))
	}
}
