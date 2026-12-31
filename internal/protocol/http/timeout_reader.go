package http

import (
	"context"
	"io"
	"time"
)

// TimeoutReader fails a Read that brings nothing within timeout. It then calls
// cancel, which has to end the request the reader belongs to, and waits for the
// pending Read, so nothing writes into the caller's buffer afterwards.
type TimeoutReader struct {
	reader   io.Reader
	timeout  time.Duration
	cancel   context.CancelFunc
	timer    *time.Timer
	timedOut bool
}

func NewTimeoutReader(r io.Reader, timeout time.Duration, cancel context.CancelFunc) *TimeoutReader {
	return &TimeoutReader{
		reader:  r,
		timeout: timeout,
		cancel:  cancel,
	}
}

func (tr *TimeoutReader) Read(p []byte) (n int, err error) {
	if tr.timedOut {
		return 0, context.DeadlineExceeded
	}
	if tr.timer == nil {
		tr.timer = time.AfterFunc(tr.timeout, tr.cancel)
	} else {
		tr.timer.Reset(tr.timeout)
	}
	n, err = tr.reader.Read(p)
	if !tr.timer.Stop() {
		tr.timedOut = true
		return n, context.DeadlineExceeded
	}
	return n, err
}
