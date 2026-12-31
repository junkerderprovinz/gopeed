package download

import (
	"bytes"
	gohttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/GopeedLab/gopeed/pkg/base"
)

// deletable is a downloader with one task whose file is dir/test.data, and the
// events the task sends.
func deletable(t *testing.T, url, dir string) (d *Downloader, id string, events chan EventKey) {
	t.Helper()
	events = make(chan EventKey, 64)
	d = newStorelessDownloader(0)
	d.Listener(func(event *Event) {
		if event.Key != EventKeyProgress {
			events <- event.Key
		}
	})
	if err := d.Setup(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	id, err := d.CreateDirect(&base.Request{URL: url + "/test.data"}, &base.Options{Path: dir, Name: "test.data"})
	if err != nil {
		t.Fatal(err)
	}
	return d, id, events
}

func waitForEvent(t *testing.T, events <-chan EventKey, want EventKey) {
	t.Helper()
	timeout := time.After(time.Minute)
	for {
		select {
		case key := <-events:
			if key == want {
				return
			}
		case <-timeout:
			t.Fatalf("no %s event", want)
		}
	}
}

func checkGone(t *testing.T, events <-chan EventKey, dir string) {
	t.Helper()
	startHandlersDone(t)
	waitForEvent(t, events, EventKeyDelete)
	select {
	case key := <-events:
		t.Errorf("the deleted task still sent %s", key)
	default:
	}
	if _, err := os.Stat(filepath.Join(dir, "test.data")); !os.IsNotExist(err) {
		t.Errorf("the deleted task's file is there again: %v", err)
	}
}

func TestDownloader_DeleteThatOvertakesTheStartKeepsTheTaskGone(t *testing.T) {
	server := startTestDataServer(200 * time.Millisecond)
	defer server.Close()
	dir := t.TempDir()
	d, id, events := deletable(t, server.URL, dir)
	waitForEvent(t, events, EventKeyStart)
	filter := func() *TaskFilter { return &TaskFilter{IDs: []string{id}} }
	if err := d.Pause(filter()); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, events, EventKeyPause)

	task := d.GetTask(id)
	task.lock.Lock()
	if err := d.Continue(filter()); err != nil {
		t.Fatal(err)
	}
	if err := d.Delete(filter(), true); err != nil {
		t.Fatal(err)
	}
	task.lock.Unlock()
	checkGone(t, events, dir)
}

func TestDownloader_DeleteDuringTheResolveKeepsTheTaskGone(t *testing.T) {
	asked, answer := make(chan struct{}), make(chan struct{})
	data := make([]byte, 1<<20)
	server := httptest.NewServer(gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
		if r.Header.Get("Range") == "" {
			close(asked)
			<-answer
		}
		gohttp.ServeContent(w, r, "test.data", time.Time{}, bytes.NewReader(data))
	}))
	defer server.Close()
	dir := t.TempDir()
	d, id, events := deletable(t, server.URL, dir)
	<-asked
	if err := d.Delete(&TaskFilter{IDs: []string{id}}, true); err != nil {
		t.Fatal(err)
	}
	close(answer)
	checkGone(t, events, dir)
}
