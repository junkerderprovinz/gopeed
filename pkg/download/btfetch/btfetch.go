// Package btfetch adds BitTorrent to a downloader. It lives apart from
// pkg/download so that a program downloading only over HTTP does not link
// anacrolix/torrent.
package btfetch

import (
	"github.com/GopeedLab/gopeed/internal/fetcher"
	"github.com/GopeedLab/gopeed/internal/protocol/bt"
)

// New returns the fetcher manager for magnet links and torrent files, for
// DownloaderConfig.FetchManagers or download.Boot.
func New() fetcher.FetcherManager {
	return new(bt.FetcherManager)
}
