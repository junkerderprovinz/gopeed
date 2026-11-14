// Package ed2kfetch adds eD2k links to a downloader.
package ed2kfetch

import (
	"github.com/GopeedLab/gopeed/internal/fetcher"
	"github.com/GopeedLab/gopeed/internal/protocol/ed2k"
)

// New returns the fetcher manager for ed2k:// links, for
// DownloaderConfig.FetchManagers or download.Boot.
func New() fetcher.FetcherManager {
	return new(ed2k.FetcherManager)
}
