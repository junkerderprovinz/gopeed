package http

import (
	"encoding/json"
	"testing"

	"github.com/GopeedLab/gopeed/internal/fetcher"
	"github.com/GopeedLab/gopeed/pkg/base"
)

// The downloader writes out what Store returned while the connections go on.
func TestFetcherManager_StoreTakesASnapshotOfTheConnections(t *testing.T) {
	f := &Fetcher{meta: &fetcher.FetcherMeta{Res: &base.Resource{Range: true, Size: 100}}}
	first := &connection{State: connDownloading, Chunk: newChunk(0, 99)}
	f.connections = []*connection{first}
	data, err := new(FetcherManager).Store(f)
	if err != nil {
		t.Fatal(err)
	}

	// Another connection takes the second half.
	first.Chunk.End = 49
	f.connections = append(f.connections, &connection{ID: 1, State: connConnecting, Chunk: newChunk(50, 99)})

	saved, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	var restored fetcherData
	if err := json.Unmarshal(saved, &restored); err != nil {
		t.Fatal(err)
	}
	var left int64
	for _, c := range restored.Connections {
		left += c.Chunk.remain()
	}
	if left != 100 {
		t.Fatalf("the saved connections cover %d of 100 bytes", left)
	}
}
