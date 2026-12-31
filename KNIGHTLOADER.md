# The knightloader branch

This branch is the gopeed that [KnightLoader](https://github.com/junkerderprovinz/knightloader) builds against: the latest gopeed release plus the changes KnightLoader needs.

- Locking for the task list and for task status and progress, which the downloader's own goroutines read while other calls change them.
- Mirror URLs for an HTTP download (`ReqExtra.Mirrors`). A ranged download spreads its connections over the URL and its mirrors, and moves a connection to another source when its own refuses it or keeps failing. No source holds more than its even share of the connections, so the connections of a dead source wait rather than crowd onto the others.
- `ReqExtra.Once` for a link that answers a single request, as a free hoster's can, and turns every later one away even while it advertises ranges. Such a download is read whole from the response its resolve opened. Upstream closes that response after the prefetch and asks for the rest with a range.
- `Downloader.Stream`, which reads a file of a running HTTP task. A read waits for bytes that have not arrived, and the task moves one of its connections to the read position.
- `Downloader.ResolveContext`: a resolve the caller can give up on. Once its context ends, a result that `Create` never took is closed, along with its prefetch. `Downloader.Discard` does the same on demand and returns when the close is done.
- Locking for an HTTP download's connection list, which saving the task reads while the download loop adds to it.
- An HTTP download restored from a saved task starts at once. Upstream first waits ten seconds for a prefetch that only a fresh resolve starts.
- Request headers stay on the link's own host when it redirects to another one.
- A torrent whose file path leaves the torrent's own folder is refused when its file list arrives. The storage would only keep such a file inside the download folder, and it creates the empty files of a torrent at that moment, before the caller sees the list.
- A downloader speaks only HTTP unless the caller adds more: `FetchManagers: append(download.DefaultFetchManagers(), btfetch.New(), ed2kfetch.New())`, or `download.Boot(btfetch.New(), ed2kfetch.New())`. A program that imports only `pkg/download` and the HTTP packages links neither anacrolix/torrent nor goed2k, so `go mod tidy` leaves both out of its `go.mod`. A test in `pkg/download` fails if a rebase brings either back into that package. gopeed's own server, desktop and mobile builds (`pkg/rest`) and its CLI add both.

Apart from the path check, BitTorrent is gopeed's own. KnightLoader hands its torrents to qBittorrent.

KnightLoader pins the branch with a `replace` directive in its `go.mod` that points at a commit here. Because this is the fork's default branch, Renovate in KnightLoader proposes the new head whenever the branch moves.

## Fixes from newer gopeed versions

The branch already has these fixes that gopeed made after the release it is based on. When a rebase onto a newer release conflicts in one of them, take upstream's version and keep the test.

- Taken over: a file extension for links whose URL has none (#1495, #1673), faster growth of the connection count (#1530) and HTML entities in file names (#1651).
- An added extension is the usual one, `.jpg` and not `.jfif`, and a `text/plain` file such as `README` keeps its name (differs from #1673).
- A range answered with the whole file, an error page or another part is never written at the range's offset. The only connection of a download starts the file again with a whole answer, and any other wrong answer counts as a failure (#1459).
- A pause before the first start drops the prefetched bytes from the count as well (#1462).
- Saving a task works on a copy of the connections and their ranges (part of #1464).
- A retry cannot close the previous run's channel (part of #1465).
- A file of unknown size is read whole and starts over after a pause. If it is cut off, the download fails instead of being reported done (#1467).
- A partial answer to the resolve gives the size of the file, not of the part (#1545).
- A read that times out ends its request and is over before its buffer is used again, and a pause ends a prefetch that hangs (#1597, #1606).
- A task deleted while it starts or pauses stays deleted (#1658).

## Staying on the latest release

`.github/workflows/knightloader-sync.yml` runs every Monday and can also be started by hand. It looks up the newest gopeed release tag (`vX.Y.Z`; pre-releases are skipped). If the branch is still based on an older release, the job rebases the commits above that release onto the new tag and runs `go vet ./...` plus the tests in `internal/protocol/http` (with `-race`) and `pkg/download` and the storage test in `internal/protocol/bt`. It force-pushes the branch only when all of them pass.

When the rebase hits a conflict or a check fails, nothing is pushed. The workflow opens an issue named after the tag instead, or comments on it if one is already open. To fix it by hand, rebase onto the tag locally, resolve the conflict, run the same tests and push with `--force-with-lease`.

## Why there are no gopeed workflows here

The workflow token may not push a change to `.github/workflows`, and gopeed edits its own workflows in most releases. So this branch removes them, and the sync job keeps them out when a rebase brings them back.
