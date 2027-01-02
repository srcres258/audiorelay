# audiorelay architecture

## Goal

Relay the audio track of an upstream live TV stream to mobile listeners over
cellular networks with minimal bandwidth, using only standard, publicly
specified protocols.

Constraints that drive the design:

- Upstream is usually HLS (`m3u8` + MPEG-TS or fMP4), possibly DRM-free IPTV.
- Downstream is a phone on 4G/5G; bandwidth matters more than latency.
- Clients should be existing players (VLC for Android first), not custom apps.
- Deployment target is NixOS on several architectures.
- The first demo must be small; the boundaries must allow later replacement.

## Layering

```
┌─────────────────────────────────────────────────────────────┐
│ client (VLC / mpv): HTTP GET http://[addr]:8000/tv.opus     │
└───────────────────────────────▲─────────────────────────────┘
                                │ Ogg Opus over HTTP/1.1 over TCP/IPv6
┌───────────────────────────────┴─────────────────────────────┐
│ Icecast: mountpoint, fan-out, per-client buffering           │
└───────────────────────────────▲─────────────────────────────┘
                                │ listener status (planned)
                         ┌──────┴──────┐
                         │ relay state │
                         └──────┬──────┘
                                │ icecast:// source protocol
┌───────────────────────────────┴─────────────────────────────┐
│ pipeline (media plane): ffmpeg + Go Icecast source client     │
│ demux → decode audio → resample → libopus encode → Ogg → PUT  │
└───────────────────────────────▲─────────────────────────────┘
                                │ loopback HLS
┌───────────────────────────────┴─────────────────────────────┐
│ hlsfetch: Go HTTP(S) session → cache → local HLS replay       │
└───────────────────────────────▲─────────────────────────────┘
                                │ browser-shaped HTTP(S)
┌───────────────────────────────┴─────────────────────────────┐
│ upstream HLS origin                                           │
└─────────────────────────────────────────────────────────────┘

relay (control plane) owns the hlsfetch and pipeline lifecycles.
```

Three independent failure domains: the upstream stream, the transcoder, the
distribution server. Keeping them separate is what makes the demo simple and
the later evolution cheap.

### Why Icecast in the first version

A correct Ogg Opus live endpoint is not "pipe ffmpeg stdout to every socket".
New listeners need `OpusHead`/`OpusTags`, must start on an Ogg page boundary,
slow clients must not stall the encoder, and the buffer must stay bounded so
latency does not creep. Icecast already implements this. Go only implements the
single upstream Icecast source client; it does not reimplement listener fan-out
or buffering.

### Listener-aware upstream lifecycle

The listener-aware implementation starts with a silent mount and polls
Icecast listener status. It does not fetch the HLS origin or start the real
transcoder until a listener appears.

The implementation uses **Option A: keep the Icecast mount alive while
stopping the real upstream**. The mount must not disappear when the last
listener leaves, because a missing mount creates a wake-up paradox: a new
client gets `404`, and Icecast has no listener to report to the relay.

The relay starts in the dormant state with the silent mount. Its state machine
is:

```text
             listener count > 0
 dormant ─────────────────────────► starting ──► active
   ▲                                  │             │
   │                                  │ failure     │ count becomes 0
   │                                  ▼             ▼
   └──────────── silent mount ◄──── grace timer ◄── idle grace
```

More precisely:

- **Active:** a real HLS feed, ffmpeg decoder/Opus encoder and Icecast source
  publisher are running.
- **Idle grace:** the listener count is zero, but the real pipeline remains
  alive for a configurable grace period. The default is two minutes; a new
  listener cancels the timer without an upstream restart.
- **Dormant:** after the grace period, the relay stops `hlsfetch` and ffmpeg,
  so it makes no upstream playlist, segment, key or initialisation-segment
  requests. A long-lived Icecast source session continues to publish valid
  silent Ogg Opus pages to the same mount.
- **Starting:** when Icecast reports a listener, the relay starts the real
  feed and pipeline, then switches the persistent source from silence to the
  real encoded audio. The mount remains available during startup instead of
  returning `404`; the startup delay is therefore audible silence rather than
  a connection failure.

The idle source must emit a valid Ogg Opus stream with `OpusHead` and
`OpusTags`, page boundaries and monotonically progressing timestamps. It must
not repeatedly reconnect the Icecast source or create a second mount. The
implementation therefore needs a persistent source/output boundary capable of
switching between a low-cost silence producer and the ffmpeg producer; the
current one-shot `Pipeline` contract is not sufficient by itself.

Listener counts will be obtained from Icecast's status interface for the
configured mount, using a bounded polling interval. The status client must
handle temporary status failures conservatively: it must not stop a real
upstream merely because one status request failed. The listener count reaching
zero starts the grace timer; a positive count cancels it. The final stop and a
concurrent wake-up must be serialized so that a listener cannot be lost during
the transition.

This mode should expose a configurable idle grace duration (default `2m`) and
status polling interval. The status endpoint can be configured explicitly with
`-icecast-status-url`; otherwise it is derived as `/status-json.xsl` from the
Icecast output URL. It is never inferred from the source password. The tests
cover the important properties: the mount accepts a client while dormant, a
new client wakes the real pipeline, and the upstream/feed stops after the
grace period once the count returns to zero.

### Wire format decision

`Opus → Ogg (RFC 7845) → HTTP/1.1 → TCP → IPv6`, 32 kbps VBR stereo,
48 kHz, 20 ms frames.

- Opus is a codec (RFC 6716), not an application-layer protocol; Ogg Opus is
  the container and HTTP is the delivery mechanism.
- TCP vs UDP does not meaningfully change bitrate at these rates; upstream HLS
  already dominates end-to-end latency, so RTP/WebRTC buys little here.
- 32 kbps stereo is a starting point for TV audio, not a guarantee of quality.
  Expect to compare 24/32/40/48 kbps by ear before settling.
- HTTPS is deferred for the LAN demo; the switch is a deployment change, not a
  redesign.

## Packages

| Package | Responsibility | Must not know about |
|---|---|---|
| `internal/config` | `Config` struct, parsing, validation | ffmpeg flags, Icecast internals |
| `internal/hlsfetch` | upstream HLS requests, cache and local replay endpoint | ffmpeg flags, Icecast, restart policy |
| `internal/pipeline` | `Spec`, `Pipeline` interface, `Backend`, ffmpeg backend | listeners, origin HTTP, restart policy |
| `internal/relay` | feed/pipeline lifecycle, restart policy, logging | media formats, playlist details |
| `cmd/audiorelay` | flag wiring, signal handling, exit codes | anything but composition |

Interfaces are defined at the point of use and kept small so implementations
can be swapped without touching callers.

### pipeline contract

```go
type Pipeline interface {
    Start(ctx context.Context) error
    Wait() error
    Stop(ctx context.Context) error
}
```

`Start` returns promptly; `Wait` reports the terminal result; `Stop` is
idempotent and safe after exit. Cancelling the `Start` context is equivalent to
`Stop`. The backend owns its own process management, stderr capture and error
mapping, so the relay never inspects ffmpeg output directly.

The initial `FFmpegBackend` starts an `ffmpeg` executable found on `PATH`.
It extracts the first audio stream, encodes it as Opus, and muxes Ogg to
`pipe:1`. Go then uses HTTP PUT with Basic authentication to publish the bytes
to the configured Icecast mount. This keeps the source password in Go memory
rather than in ffmpeg's process arguments. The backend keeps the last 64 KiB
of stderr for process error reporting, sends an interrupt for normal shutdown,
and falls back to killing the process when the stop context expires.

#### Upstream network options

Input options are passed before `-i`:

| Option | Value | Purpose |
|---|---|---|
| `-rw_timeout` | 10 s | bound connect and read stalls on every upstream request |
| `-reconnect`, `-reconnect_streamed` | 1 | best-effort protocol-level reconnect |
| `-reconnect_delay_max` | 4 s | cap that reconnect delay |
| `-seg_max_retry` | 3 | re-fetch a segment instead of skipping it |

`rw_timeout` is the load-bearing option. ffmpeg's HLS demuxer forwards only
`headers`, `user_agent`, `cookies`, `http_proxy`, `referer`, `rw_timeout`,
`icy` and `prefer_libcurl` from the input AVIO to the playlist and segment
requests it opens itself (`libavformat/aviobuf.c: ffio_copy_url_options`).
The `reconnect*` options are **not** in that list, so they only affect the
connection ffmpeg already owns and are best effort at most.

Two consequences shape the remaining gaps:

- A failed playlist reload (`Failed to reload playlist`) is fatal in
  `hls.c: reload_playlist()`; there is no retry and no option to enable one.
  A short upstream outage therefore still ends the ffmpeg process.
- `seg_max_retry` only helps segment opens, where the ffmpeg default of 0
  skips the segment on the first error and leaves an audible gap.

HTTP(S) HLS inputs now use the Go fetch layer described in
[upstream-fetch.md](upstream-fetch.md): playlist parsing, browser-shaped
requests, retry, a rolling cache and a local replay endpoint. ffmpeg sees
only `127.0.0.1`, so a failed origin playlist reload freezes the local view
instead of terminating the decoder. HTTP(S) inputs that are not HLS are
rejected rather than passed directly to ffmpeg; the direct path remains only
for non-HTTP protocols.

#### Downstream watchdog

ffmpeg's Ogg stdout is an unbuffered pipe into the Icecast upload. A sink that
stops consuming therefore stops ffmpeg from reading its input, which silently
stalls decoding. The backend watches in-flight writes and cancels the upload
when ffmpeg has been blocked for 15 s, so the pipeline ends and the relay
restarts it instead of leaving a zombie behind a dead socket. The Icecast
client bounds dialing and the source handshake with a 10 s timeout and enables
TCP keepalive with a 30 s period.

### relay contract

`Run(ctx)` currently owns the feed and restart lifecycles: it starts one HLS
feed before the first pipeline, maps its local replay URL to
`pipeline.Spec.Input`, then starts, waits for and retries the pipeline. The
feed stays alive across pipeline restarts, preserving its origin session and
cached segments. A non-HLS HTTP(S) input is rejected as a permanent
configuration error instead of being mapped directly to ffmpeg; non-HTTP
inputs keep the direct `Config.Input` mapping. In the current always-on mode,
the relay starts this lifecycle immediately rather than waiting for a listener.

The listener-aware mode adds a higher-level lifecycle around this contract.
The relay keeps a persistent Icecast source publisher alive, starts the real
feed and pipeline only in the active state, and calls `Feed.Stop` when the
dormant state is entered. The publisher continues emitting silence while the
feed and ffmpeg are stopped. Pipeline failures remain transient and
restartable, while listener transitions and pipeline restarts do not tear down
the mount seen by clients. Permanent failures (for example a non-HLS HTTP
input, rejected playlist, or invalid sink) end `Run` with
the error rather than being retried with backoff, so the CLI exits with
`EX_CONFIG` (78) and systemd leaves the service stopped instead of looping.

In the current always-on mode, pipeline failures retry with capped
exponential backoff. The production
defaults are a 1-second initial delay, a 2-second maximum delay, a 10-second
healthy-run reset period, and a 5-second stop timeout. Both the cap and the reset period are deliberately short. In the current
always-on mode, every restart tears down the Icecast source connection, so the
mount disappears for the length of the backoff and new listeners receive 404
until the source is back. The listener-aware persistent-mount mode removes
this listener-visible gap. A local fault-injection
run (live HLS origin, 8 s upstream outage, listener polled every 300 ms) left
the mount unreachable for 14.7 s with a 30 s cap versus 8.8 s with a 2 s cap,
so the cap and not the outage itself dominated the visible gap. A pipeline
that survived for 10 seconds is treated as healthy again, which stops repeated
short failures from escalating the gap. Permanent pipeline
failures, such as invalid Icecast credentials or an
upstream HTTP 4xx that prevents ffmpeg from opening the configured input, are
returned immediately instead of retried. Later HLS segment 404s remain
transient because live playlists can briefly reference unavailable segments.
Cancellation stops the
current pipeline and returns `nil`, so the CLI can distinguish operator-
initiated stop from failure.

### Active-stream health checks

In listener-aware mode, the feed records the arrival time of the last *new,
complete* HLS segment and the duration of its last fetch (including retries).
Playlist reload success without new media does not refresh that timestamp.
While listeners are present, each status poll compares its age against the
larger of 15 seconds and three playlist target durations. A stale feed causes
an active-pipeline stop, a switch to real-time silence, and a new feed/encoder
startup after the short retry backoff. This also resets the upstream HTTP
session. A short interruption may be audible; silence cannot restore audio
that the origin has not published. Non-HLS inputs do not have segment health
stats and rely on the existing ffmpeg and downstream error detection.

The Icecast status poll also distinguishes a present mount with zero listeners
from a missing mount. Two consecutive missing results after startup grace (or
once the mount has already been seen) rebuild the source connection, even if
its PUT has not returned an error. Network/JSON errors are not interpreted as
missing mounts. Icecast status does not expose individual listener HTTP 404
responses: mount disappearance is the observable signal. Rebuilding the source
interrupts existing listeners; restoring the mount helps new clients connect.

## Configuration surface (first version)

| Flag | Meaning | Default |
|---|---|---|
| `-input` | upstream media URL | required |
| `-output` | sink URL (Icecast source URL) | required |
| `-bitrate` | Opus target bitrate, `6k`–`510k` | `32k` |
| `-channels` | output channels, `1` or `2` | `2` |
| `-sample-rate` | output sample rate: 8000, 12000, 16000, 24000, or 48000 Hz | `48000` |
| `-log-level` | structured log level: debug, info, warn, or error | `info` |
| `-icecast-status-url` | listener status JSON endpoint | derived from output |
| `-idle-stop-delay` | no-listener grace before stopping upstream | `2m` |
| `-listener-poll-interval` | Icecast listener status polling interval | `5s` |

`-input` and `-output` must be absolute URLs. The configuration package does
not restrict their schemes: choosing a supported upstream protocol and sink
remains the responsibility of the selected pipeline backend.

Later: a configuration file for multiple channels.

### Credentials

`-source-password-file` reads the Icecast source password from a file and
inserts it into the sink URL only in process memory. The password must not be
put in `-output`, which would expose it in `ps` output and shell history.

The NixOS module maps `services.audiorelay.sourcePasswordFile` to systemd
`LoadCredential=source-password:…`; it passes only the private credential-file
path to audiorelay. The option is intentionally a string, not a Nix path, so a
secret manager's runtime file is not copied to the Nix store. The service uses
`Restart=on-failure` and prevents restart for exit status 78 (`EX_CONFIG`), so
permanent configuration or upstream failures do not create a systemd restart
loop.

## Nix packaging

- `buildGoModule` with `subPackages = [ "cmd/audiorelay" ]`.
- `CGO_ENABLED=0` while no native libraries are linked.
- `makeWrapper` prepends ffmpeg to `PATH`; Icecast stays a separate service so
  it can be restarted and configured independently.
- `systems` starts with `x86_64-linux` and `aarch64-linux`. Go cross-compiles
  easily, but nixpkgs coverage for ffmpeg/Icecast on `riscv64-linux` and
  `loongarch64-linux` must be verified before those are added to the matrix.
- Low-power boards can run Icecast only, with transcoding on a stronger host,
  because the two are already separate processes.

## Verification

`scripts/e2e-smoke.sh` runs a deterministic local integration path:

```text
lavfi sine → AAC/HLS over local HTTP → audiorelay → Icecast → Ogg Opus capture
```

It uses temporary ports and directories, disables Icecast's connection burst
only for the measurement, checks the OggS signature, probes Opus/stereo/48 kHz
metadata, and verifies that the measured bitrate remains in a broad expected
20–100 kbit/s range around the 32 kbit/s target. Unconstrained VBR is
content-dependent, especially for synthetic test signals. A real broadcaster URL is useful for manual
compatibility testing, but is intentionally not required for the smoke test.

## Deliberate non-goals for the demo

- No web UI, database, accounts or multi-tenant auth.
- No adaptive bitrate ladders or per-listener transcoding.
- No HLS output, no video passthrough.
- No custom HTTP broadcast implementation.

## Open questions

1. Whether to keep Icecast long-term or migrate to a Go broadcast sink; the
   answer depends on measured listener counts and latency requirements.
2. IPv6 only, or dual-stack? The demo targets ULA/link-local-free addresses;
   phones outside the LAN need WireGuard/Tailscale or a public address.
3. Background playback behaviour of candidate Android players with an
   unbounded Ogg Opus HTTP stream — needs measurement, not documentation
   reading.
4. Whether the dormant silence source should be a native Go Ogg Opus producer
   or a separately supervised low-cost encoder. The listener-aware lifecycle
   itself is decided: use the persistent-mount design above, not a mount that
   disappears and relies on client retries.
