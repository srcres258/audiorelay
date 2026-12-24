// Package hlsfetch fetches an upstream HLS stream, retains a bounded rolling
// cache of complete media segments, and serves that cache from a local HLS
// endpoint for the media pipeline.
package hlsfetch

import "errors"

var (
	// ErrNotHLS means the input did not contain an HLS playlist. HTTP(S)
	// inputs are rejected by the relay instead of being passed directly to
	// ffmpeg; non-HTTP protocols may retain their direct-input behaviour.
	ErrNotHLS = errors.New("input is not an HLS playlist")

	// ErrPermanent marks a source that cannot become usable without changing
	// configuration, such as an unsupported encrypted HLS format or an
	// origin that rejects the initial playlist with a non-retryable status.
	ErrPermanent = errors.New("hls fetch: permanent failure")
)
