// Package hlsfetch fetches an upstream HLS stream, retains a bounded rolling
// cache of complete media segments, and serves that cache from a local HLS
// endpoint for the media pipeline.
package hlsfetch

import "errors"

var (
	// ErrNotHLS means an HTTP(S) input did not contain an HLS playlist. The
	// relay uses it to retain the existing direct-input behaviour for a
	// progressive stream.
	ErrNotHLS = errors.New("input is not an HLS playlist")

	// ErrPermanent marks a source that cannot become usable without changing
	// configuration, such as an unsupported encrypted HLS format or an
	// origin that rejects the initial playlist with a non-retryable status.
	ErrPermanent = errors.New("hls fetch: permanent failure")
)
