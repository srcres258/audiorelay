# Upstream media fetching in Go

## Goal

Move every upstream network request out of ffmpeg and into the Go process.
ffmpeg keeps demuxing, decoding and encoding, but reads a local HLS feed
instead of the origin.

Two problems are solved at once:

- Resilience. ffmpeg's HLS demuxer has no retry for a failed playlist reload
  (`hls.c: reload_playlist()` returns the error; the process then exits) and
  does not receive the HTTP reconnect options for the playlist and segment
  requests it opens itself. No ffmpeg flag can remove that fatal path. See
  [architecture.md](architecture.md#upstream-network-options).
- Network identity. ffmpeg announces itself with an `Lavf/...` user agent and
  opens a fresh TCP/TLS connection per segment, which is a clear automated
  client signature. Once the fetch layer is Go, ffmpeg never appears on the
  wire.

```
origin CDN
   │  HTTPS/2, browser-shaped identity, one reused connection
   ▼
internal/hlsfetch  ── playlist tracking ── segment prefetch ── rolling cache
   │  127.0.0.1:<ephemeral>/index.m3u8   (never advertises a missing segment)
   ▼
ffmpeg (demux → decode → libopus → Ogg)  ──►  Go Icecast source  ──►  Icecast
```

The feed belongs to the relay, not to the pipeline: it outlives ffmpeg
restarts, so a restart no longer discards fetched media or the origin
connection. In the listener-aware lifecycle, the relay stops this feed when the Icecast
mount has been idle for the configured grace period; dormant mode therefore
makes no origin requests. The Icecast mount remains alive through a separate
silent Ogg Opus source, so a new client can be observed and wake the feed
without relying on a `404` retry.

## Package boundary

| Package | Responsibility | Must not know about |
|---|---|---|
| `internal/hlsfetch` | playlist parsing, fetch policy, segment cache, local replay server | ffmpeg flags, Icecast, restart policy |
| `internal/relay` | owns the feed lifetime, maps `Config` → local `pipeline.Spec.Input` | playlist semantics |
| `internal/pipeline` | decodes the local feed | where the media originally came from |

`hlsfetch` exposes a small lifecycle boundary:

```go
type Feed interface {
    // Start begins fetching and returns the local playlist URL that
    // ffmpeg should consume. It returns promptly once the first segments
    // are cached, or an error if the source is unusable.
    Start(ctx context.Context) (playlistURL string, err error)

    // Stats reports cache depth and fetch behaviour for logs and tests.
    Stats() Stats

    // Stop releases the local listener and the origin connection.
    Stop(ctx context.Context) error
}
```

The relay requires every `http`/`https` input to be an HLS playlist and selects
a Go fetch feed for it. A non-HLS HTTP(S) response is a permanent configuration
error rather than a fallback to direct ffmpeg access, so ffmpeg never connects
directly to an HTTP origin. Non-HTTP inputs may retain the direct behaviour.

## Playlist model

Supported in the first milestone:

- master playlist → first variant, then the media playlist it points at
- `EXT-X-TARGETDURATION`, `EXT-X-MEDIA-SEQUENCE`, `EXT-X-DISCONTINUITY`,
  `EXT-X-MAP` (fMP4 init segment), `EXT-X-KEY` (AES-128, passed through)
- explicit `EXT-X-BYTERANGE` (`length@offset`) on segment URIs, translated
  to `Range` requests

Explicitly rejected with `ErrPermanent` instead of failing later inside
ffmpeg: DRM (`EXT-X-SESSION-KEY`, `SAMPLE-AES`), live-low-latency
(`EXT-X-PART`), implicit byte ranges (which require previous-URI state), and
playlists that require non-GET authentication. Adding
support later is a per-feature decision, not a redesign.

## Local replay contract

- Listener on `127.0.0.1` only, ephemeral port, per-start random path token,
  so an unrelated local process cannot attach to the feed.
- `GET /index.m3u8` returns a generated live media playlist.
- `GET /seg/<seq>` serves a segment from the cache.
- `GET /init/<id>.mp4` and `GET /key/<id>` serve cached initialisation
  segments and decryption keys. The fMP4 suffix satisfies ffmpeg's HLS URL
  safety filter; neither request ever reaches the origin.

Two invariants make the fatal ffmpeg path unreachable:

1. **A segment is advertised only after its body is complete in the cache.**
   Content-Length mismatches, short reads and truncated responses are retried
   before the sequence number becomes visible.
2. **The advertised window only moves forward and never shrinks below the
   cache window.** The origin may drop a segment from its own playlist; the
   local playlist keeps advertising it until the local window rolls past it.
   If the origin is unreachable the playlist simply stops growing and ffmpeg
   waits for new segments, which it tolerates for `m3u8_hold_counters`
   reloads.

`EXT-X-DISCONTINUITY` and `EXT-X-MAP` are forwarded unchanged, so timestamp
resets and format switches stay ffmpeg's business.

### ffmpeg side

```text
-i http://127.0.0.1:<port>/<token>/index.m3u8
-protocol_whitelist file,http,tcp
-allowed_extensions ts,m4s,mp4,aac
```

`-rw_timeout`, `-reconnect*` and `-seg_max_retry` become unnecessary for the
local feed. The downstream stall watchdog in `internal/pipeline` stays: a sink
that stops reading must still end the pipeline.

## Cache

- Rolling window of `N` complete segments, default 15. With 2 s segments that
  is roughly 30 s of absorbable outage, versus the 3–6 segment window a live
  origin usually publishes.
- Entries are keyed by (playlist identity, media sequence number). Eviction
  never removes a segment the local playlist still advertises.
- Memory is bounded: the default is 15 segments and 64 MiB. At startup only
  the newest three origin segments are fetched, then the cache grows at the
  live edge; this avoids a scraper-shaped initial burst. The hard byte cap
  drops the oldest segment first, retaining one complete segment so the local
  feed remains valid.
- On ffmpeg (re)start the local playlist begins at the oldest cached segment,
  so a restart resumes from cache instead of re-downloading.

## Fetch policy

### Identity (fixed, never randomised)

One internal profile stands in for "a person on Windows 10 watching this
stream in Chrome". Randomising user agents or languages is itself a signature;
consistency is what makes the traffic look human.

| Header | Value |
|---|---|
| `User-Agent` | Chrome on Windows 10, stable channel |
| `sec-ch-ua*` | matching the same Chrome major version as the UA |
| `Accept` | `*/*` for playlist and segment fetches |
| `Accept-Language` | one fixed value, e.g. `zh-CN,zh;q=0.9,en;q=0.8` |
| `Accept-Encoding` | `gzip, deflate`; once we set it, Go stops auto-decoding, so gzip is decoded with `compress/gzip` and `br` is omitted only to avoid a dependency |
| `Sec-Fetch-Site` / `-Mode` / `-Dest` | `same-origin` / `cors` / `empty` |
| `Priority` | `u=1, i` |
| `Referer` | configurable, defaults to the origin site root |

Per-origin session state is kept like a browser tab: one HTTP/2 connection,
cookie jar, TLS session cache. The UA and `sec-ch-ua` versions must always
agree; a mismatch is a stronger signal than a missing header.

### Timing

- Playlist reload follows `EXT-X-TARGETDURATION` with ±10–20 % jitter. A
  fixed loop with millisecond precision is machine-shaped.
- Prefetch follows the live edge with one or two segments of lookahead, like a
  browser player's buffer target. The whole window is never fetched in
  parallel: that is scraper behaviour and a bandwidth spike.
- Retries use full-jitter exponential backoff and honour `Retry-After`. 4xx
  responses are not retried except 408 and 429.
- A single request timeout is roughly `2 × target duration + 5 s`, with 10 s
  for connect and TLS handshake. A browser does not abandon a read after ten
  seconds of silence and reconnect.

### TLS fingerprint

The fetcher accepts an injected HTTP client, so the transport and fingerprint
strategy can change without touching playlist or cache logic:

- Current implementation: uTLS `HelloChrome_131` supplies a Chrome-shaped
  ClientHello, including GREASE and the Chrome 131 extension/cipher ordering.
  The standard `net/http` transport still owns connection pooling and HTTP/2,
  with ALPN `h2,http/1.1`. The Chrome preset must be updated together with the
  UA and `sec-ch-ua` major version when the target browser version changes.
- Direct HTTPS connections use the uTLS dialer. HTTPS connections established
  through `net/http`'s CONNECT proxy path still use the standard-library TLS
  handshake because that path does not expose a custom post-CONNECT dialer;
  proxy-specific shaping needs a separate transport implementation.

Accepted residue: Go's HTTP/2 `SETTINGS` and `WINDOW_UPDATE` sequence differs
from Chrome's. Matching it would mean writing the frame layer, which is out of
scope. The realistic goal is "not obviously a recorder", not "bit-identical to
Chrome". uTLS also adds third-party modules and requires the Nix build's
`vendorHash` to be kept current.

### What this cannot do

Header, TLS and timing shaping raise the cost of classification; they do not
defeat transport-level blocking. SNI or domain blacklists, IP blocking and TLS
interception require a different egress (tunnel, proxy, or another host), which
can be supplied through that HTTP client boundary.

## Observability

Log and expose: measured reload interval, cache depth in segments, prefetch
concurrency, retry counts with reasons, origin outage duration, delay between
a segment appearing upstream and being advertised locally.

Redaction covers more than credentials: `Set-Cookie` values, signed query
strings on segment URLs, and full header dumps must never reach the logs.

## Verification

Unit tests: playlist parsing, cache coherence, the two local-playlist
invariants, scheduler jitter bounds, header profile consistency (UA and
`sec-ch-ua` agree), and refusal of unsupported playlist features.

Fault injection against a local origin, extending the existing smoke test:

| Fault | Expected behaviour |
|---|---|
| playlist replies 5xx or RST for a few seconds | local playlist stops growing, ffmpeg keeps running |
| one segment replies 5xx | retried, then skipped only after the cache window passes |
| one segment stalls mid-body | request timeout, retry, no truncated entry in the cache |
| origin takes the whole window away | cache keeps serving, ffmpeg does not exit |
| DNS failure / connection refused | retried with jitter, cache drains, ffmpeg still running |
| origin rejects the request without cookies | session jar replays cookies on reload |

The single assertion that matters: **the ffmpeg process never exits during the
matrix**. A second assertion covers continuity: the captured Ogg stream stays
decodable and its bitrate stays in the expected range.

## Milestones

1. **Implemented:** `internal/hlsfetch`: parser, retrying fetcher, rolling
   cache, local replay server and relay wiring. Standard library only. It
   removes the fatal ffmpeg origin-reload path for supported HLS inputs.
2. **Implemented:** fixed browser identity, cookie jar, HTTP/2 connection
   reuse and target-duration jitter, all with the standard library.
3. **Implemented:** listener-aware upstream lifecycle. Stop this feed in
   dormant mode after two minutes without listeners, while a persistent
   Icecast source publishes silence and wakes the real feed when a listener
   appears.
4. Replaceable egress (proxy/tunnel) for transport-level blocking, including
   a proxy-aware uTLS transport if HTTPS proxying is required.

## Open questions

1. Default cache window and byte cap for low-memory boards.
2. Whether low-latency HLS (`EXT-X-PART`) is worth supporting for latency.
3. Whether the dormant silence encoder should eventually be replaced by a
   native Go Ogg Opus producer; the current implementation uses a separately
   supervised low-cost ffmpeg encoder.
