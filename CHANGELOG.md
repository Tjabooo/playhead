# Changelog

## Unreleased

- A block of a piece nobody was asked for is dropped. Any block used to start its piece in memory (up to
  64 MiB each), so a peer could fill memory with every wanted piece of the file for a few MB of traffic.
- Answers to a peer (blocks, metadata pieces) wait in a queue of at most 256; further requests from a peer
  that isn't reading are ignored. 1 MB of metadata requests from such a peer used to queue 600 MB.
- Assist mode: a read that waits on the other client's file ends when the viewer hangs up or the stream is
  closed. It used to retry forever, keeping the connection open and its place in the picker (which also
  kept the stream from ever idling out).
- A chunked tracker reply cut off after a chunk no longer panics the announce task.

## v0.2.5 (2026-11-17)

- Files are sparse on Windows too. NTFS used to reserve a file's full length and, for a piece written
  far into it, fill everything before it with zeros first: next to a client that already had most of
  a 20 GB film, one piece near the end meant minutes of writing zeros and a full disk.
- Hash checks and disk writes (and reads for uploads) run off the engine's control loop, so a slow or
  full disk no longer freezes the API, the readers and every peer of that stream.
- Only pieces playhead has in its own files are offered to and uploaded to peers. In assist mode the
  other client's pieces used to be advertised too, and a request for one was answered from a hole in
  playhead's file (zeros), which peers count as bad data from that address.
- Assist mode: a piece the other client has been downloading for 8 s is fetched here too (it's most
  likely stuck on one slow peer there), and the file's head and tail are always fetched, even while
  the other client is on them: a player reads both before it starts.
- `playhead serve` removes stream caches left behind by a process that was killed.

## v0.2.4 (2026-11-17)

- Up to 40 outgoing connections are set up at once (was 12), each given 4 s (was 8): most tracker and
  DHT addresses never answer, and through a VPN the old pace found 2 of ~1000 peers in a minute.

## v0.2.3 (2026-11-15)

- Peer exchange (BEP 11, receiving): peers tell playhead about other peers.
- `start_lead_bytes` per stream: the start of the file is fetched before anyone reads it, far end
  first, so next to a client downloading in order from the front the two meet in the middle.
- New peers start with a 12-block pipeline (was 6): faster ramp-up over high-latency tunnels.

## v0.2.2 (2026-11-15)

- `playhead serve --exit-with-stdin`: exits when its parent's pipe closes, so a daemon started by
  another program never outlives it (Windows doesn't end child processes with their parent).

## v0.2.1 (2026-11-15)

- Assist mode opens the other client's file as soon as it's known: on Windows the first open by a new
  process can take up to a second, which used to land on the first seek.
- `download_limit` (bytes/s) per stream in `playhead serve`.

## v0.2.0 (2026-11-15)

- `playhead serve`: daemon mode, many streams behind a token-protected loopback JSON API.
- Assist mode: run next to another client (qBittorrent) on the same torrent. Pieces it has are
  served from its file (hash-checked, bad ones re-downloaded), pieces it's busy with are left to it,
  and playhead fetches only what readers need next. No background download.
- `playhead bench --client qbittorrent`: the same local swarm against a real qBittorrent, driven
  like a media server's "play while downloading" (sequential + first/last piece priority, reads
  held until pieceStates says verified). `--suite` runs five scenarios; `bench/qbittorrent-test.sh`
  starts a throwaway headless qBittorrent.
- HTTP readers stop when their engine stops instead of waiting for ever.

## v0.1.0 (2026-11-14)

First release: a streaming BitTorrent engine.

- Deadline piece picker: critical, window and background pieces per playhead; slow and snubbed
  peers kept off urgent pieces; late urgent blocks re-requested from faster peers and the other
  copies cancelled; seeks cancel background requests.
- HTTP range server (`/file/<n>`, `/stream`, `/status`); reads of missing pieces wait for them.
- Fail-closed network guard: every peer, tracker, DHT and DNS socket is bound to one interface
  or address; when it goes away every connection closes and nothing reconnects until it's back.
  `playhead leak-test` checks a real setup.
- Executables, disk images and archives are never downloaded, written or served.
- Magnet links + metadata exchange, .torrent files, HTTP/UDP trackers, read-only DHT, resume, uploads.
- `playhead bench`: local swarm benchmark against a naive sequential picker.
