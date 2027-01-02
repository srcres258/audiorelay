package hlsfetch

import (
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	pathpkg "path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultCacheSegments  = 15
	defaultCacheBytes     = 64 << 20
	defaultConnectTimeout = 10 * time.Second
	startupSegments       = 3
	minReloadDelay        = 250 * time.Millisecond
)

// Feed is a running upstream HLS session and a local replay server.
type Feed struct {
	sourceURL *url.URL
	client    *http.Client
	logger    *slog.Logger

	cacheSegments int
	cacheBytes    int64

	mu             sync.RWMutex
	playlistURL    *url.URL
	targetDuration time.Duration
	version        int
	endList        bool
	segments       []*cachedSegment
	segmentBySeq   map[int64]*cachedSegment
	resources      map[string]*cachedResource
	resourceByURL  map[string]*cachedResource
	bytes          int64
	nextResourceID uint64
	lastError      error
	lastSegmentAt  time.Time
	lastFetchDelay time.Duration
	reloads        uint64
	retries        uint64
	started        bool

	listener *net.TCPListener
	server   *http.Server
	token    string
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

type cachedSegment struct {
	upstreamSegment
	body []byte
	// extension is retained solely for ffmpeg's HLS URL safety filter. The
	// body still comes only from the completed in-memory cache.
	extension  string
	keyID      string
	keyLine    string
	mapID      string
	mapLine    string
	fetchDelay time.Duration
}

type cachedResource struct {
	id   string
	kind resourceKind
	body []byte
}

// Stats is a snapshot of feed health. It deliberately contains no upstream
// URL, headers, cookies or error bodies, because those commonly contain
// signed URLs and credentials.
type Stats struct {
	CachedSegments int
	CachedBytes    int64
	TargetDuration time.Duration
	Reloads        uint64
	Retries        uint64
	LastError      string
	// LastSegmentAt is when a new complete segment was last cached. A
	// successful playlist reload without new media does not reset it.
	LastSegmentAt time.Time
	// LastFetchDelay measures the last completed media segment request,
	// including HTTP retries. It does not include playlist reload time.
	LastFetchDelay time.Duration
}

// Options tunes bounds for a Feed. Zero values select the production defaults.
type Options struct {
	CacheSegments int
	CacheBytes    int64
	Client        *http.Client
	Logger        *slog.Logger
}

// New constructs a feed for an HTTP(S) HLS input. It does no network I/O until
// Start. The supplied client is intended for tests; production callers use the
// browser-shaped client returned by newBrowserClient.
func New(input string, options Options) (*Feed, error) {
	sourceURL, err := url.Parse(input)
	if err != nil {
		return nil, fmt.Errorf("parse HLS input URL: %w", err)
	}
	if sourceURL.Scheme == "" || sourceURL.Host == "" {
		return nil, fmt.Errorf("parse HLS input URL: must be an absolute URL")
	}
	if sourceURL.Scheme != "http" && sourceURL.Scheme != "https" {
		return nil, ErrNotHLS
	}
	if options.CacheSegments < 0 || options.CacheBytes < 0 {
		return nil, fmt.Errorf("cache limits must not be negative")
	}
	client := options.Client
	if client == nil {
		client, err = newBrowserClient()
		if err != nil {
			return nil, err
		}
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.Default()
	}
	segments := options.CacheSegments
	if segments == 0 {
		segments = defaultCacheSegments
	}
	bytes := options.CacheBytes
	if bytes == 0 {
		bytes = defaultCacheBytes
	}
	return &Feed{
		sourceURL:     sourceURL,
		client:        client,
		logger:        logger,
		cacheSegments: segments,
		cacheBytes:    bytes,
		segmentBySeq:  make(map[int64]*cachedSegment),
		resources:     make(map[string]*cachedResource),
		resourceByURL: make(map[string]*cachedResource),
	}, nil
}

// Start fetches enough complete media to make a local feed usable, then begins
// refreshing in the background. It returns only local loopback URL; ffmpeg
// never sees the upstream origin.
func (f *Feed) Start(ctx context.Context) (string, error) {
	if ctx == nil {
		return "", fmt.Errorf("start context must not be nil")
	}
	f.mu.Lock()
	if f.started {
		f.mu.Unlock()
		return "", fmt.Errorf("HLS feed already started")
	}
	f.mu.Unlock()

	if err := f.refresh(ctx, true); err != nil {
		return "", err
	}
	if err := f.startServer(); err != nil {
		return "", err
	}

	runCtx, cancel := context.WithCancel(context.Background())
	f.mu.Lock()
	f.cancel = cancel
	f.started = true
	f.mu.Unlock()
	f.wg.Add(1)
	go f.run(runCtx)

	playlistURL := fmt.Sprintf("http://%s/%s/index.m3u8", f.listener.Addr(), f.token)
	f.logger.Info("local HLS feed started", "cached_segments", f.Stats().CachedSegments)
	return playlistURL, nil
}

// Stop terminates refreshes and the local loopback server. It is safe to call
// after a failed Start and more than once.
func (f *Feed) Stop(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("stop context must not be nil")
	}
	f.mu.Lock()
	cancel := f.cancel
	server := f.server
	f.cancel = nil
	f.started = false
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if server != nil {
		if err := server.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("stop local HLS server: %w", err)
		}
	}
	wait := make(chan struct{})
	go func() {
		f.wg.Wait()
		close(wait)
	}()
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats returns a race-free health snapshot.
func (f *Feed) Stats() Stats {
	f.mu.RLock()
	defer f.mu.RUnlock()
	stats := Stats{
		CachedSegments: len(f.segments),
		CachedBytes:    f.bytes,
		TargetDuration: f.targetDuration,
		Reloads:        f.reloads,
		Retries:        f.retries,
		LastSegmentAt:  f.lastSegmentAt,
		LastFetchDelay: f.lastFetchDelay,
	}
	if f.lastError != nil {
		stats.LastError = f.lastError.Error()
	}
	return stats
}

func (f *Feed) run(ctx context.Context) {
	defer f.wg.Done()
	for {
		delay := f.reloadDelay()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if err := f.refresh(ctx, false); err != nil {
			if ctx.Err() != nil {
				return
			}
			f.mu.Lock()
			f.lastError = errors.New(redactURL(err.Error()))
			f.retries++
			f.mu.Unlock()
			f.logger.Warn("upstream HLS refresh failed; serving cached feed", "error", redactURL(err.Error()))
		}
	}
}

func (f *Feed) reloadDelay() time.Duration {
	f.mu.RLock()
	duration := f.targetDuration
	endList := f.endList
	f.mu.RUnlock()
	if endList {
		return time.Hour
	}
	if duration <= 0 {
		duration = time.Second
	}
	// A stable random range avoids the perfectly periodic playlist polling
	// associated with recorders, while preserving the live edge.
	factor := 0.9 + mathrand.Float64()*0.2
	delay := time.Duration(float64(duration) * factor)
	if delay < minReloadDelay {
		return minReloadDelay
	}
	return delay
}

func (f *Feed) refresh(ctx context.Context, initial bool) error {
	playlistURL := f.sourceURL
	f.mu.RLock()
	if f.playlistURL != nil {
		playlistURL = f.playlistURL
	}
	f.mu.RUnlock()

	body, err := f.get(ctx, playlistURL, "playlist", "")
	if err != nil {
		return err
	}
	playlist, variant, err := parsePlaylist(body, playlistURL)
	if err != nil {
		return err
	}
	if variant != nil {
		body, err = f.get(ctx, variant, "playlist", "")
		if err != nil {
			return err
		}
		playlist, variant, err = parsePlaylist(body, variant)
		if err != nil {
			return err
		}
		if variant != nil {
			return fmt.Errorf("%w: nested HLS master playlist", ErrPermanent)
		}
	}

	f.mu.Lock()
	f.playlistURL = playlist.url
	f.targetDuration = playlist.targetDuration
	f.version = playlist.version
	f.endList = playlist.endList
	f.reloads++
	lastSequence := int64(-1)
	if len(f.segments) > 0 {
		lastSequence = f.segments[len(f.segments)-1].sequence
	}
	f.mu.Unlock()

	start := 0
	if initial && len(playlist.segments) > startupSegments {
		// Start near the live edge instead of downloading an entire long
		// origin window in a burst. The cache grows to its configured window
		// during normal playback.
		start = len(playlist.segments) - startupSegments
	}
	for index, segment := range playlist.segments {
		if index < start || (!initial && segment.sequence <= lastSequence) {
			continue
		}
		f.mu.RLock()
		_, exists := f.segmentBySeq[segment.sequence]
		f.mu.RUnlock()
		if exists {
			continue
		}
		cached, err := f.fetchSegment(ctx, segment)
		if err != nil {
			return fmt.Errorf("fetch segment %d: %w", segment.sequence, err)
		}
		f.addSegment(cached)
		lastSequence = segment.sequence
	}
	return nil
}

func (f *Feed) fetchSegment(ctx context.Context, segment upstreamSegment) (*cachedSegment, error) {
	keyID, err := f.fetchResource(ctx, segment.key)
	if err != nil {
		return nil, err
	}
	mapID, err := f.fetchResource(ctx, segment.initialization)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	body, err := f.get(ctx, segment.uri, "segment", segment.byteRange)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 {
		return nil, fmt.Errorf("empty segment response")
	}
	return &cachedSegment{
		upstreamSegment: segment,
		body:            body,
		extension:       localSegmentExtension(segment),
		keyID:           keyID,
		keyLine:         localResourceLine(segment.key, keyID),
		mapID:           mapID,
		mapLine:         localResourceLine(segment.initialization, mapID),
		fetchDelay:      time.Since(started),
	}, nil
}

func (f *Feed) fetchResource(ctx context.Context, resource *upstreamResource) (string, error) {
	if resource == nil {
		return "", nil
	}
	identity := string(resource.kind) + "\x00" + resource.uri.String() + "\x00" + resource.byteRange
	f.mu.RLock()
	cached := f.resourceByURL[identity]
	f.mu.RUnlock()
	if cached != nil {
		return cached.id, nil
	}
	body, err := f.get(ctx, resource.uri, "segment", resource.byteRange)
	if err != nil {
		return "", err
	}
	if len(body) == 0 {
		return "", fmt.Errorf("empty %s response", resource.kind)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if cached = f.resourceByURL[identity]; cached != nil {
		return cached.id, nil
	}
	f.nextResourceID++
	cached = &cachedResource{
		id:   strconv.FormatUint(f.nextResourceID, 36),
		kind: resource.kind,
		body: body,
	}
	f.resources[cached.id] = cached
	f.resourceByURL[identity] = cached
	return cached.id, nil
}

// localResourceLine rewrites the only upstream URL in a KEY or MAP tag to
// the loopback resource, retaining the decryption IV. BYTERANGE is omitted:
// the cached resource already contains exactly the requested bytes.
func localSegmentExtension(segment upstreamSegment) string {
	extension := strings.ToLower(pathpkg.Ext(segment.uri.Path))
	switch extension {
	case ".ts", ".m4s", ".mp4", ".aac":
		return extension
	default:
		// ffmpeg identifies MPEG-TS by probing the body. A .ts suffix gives
		// that probe a safe default for origins that use opaque segment URLs.
		return ".ts"
	}
}

func localResourceLine(resource *upstreamResource, id string) string {
	if resource == nil || id == "" {
		return ""
	}
	switch resource.kind {
	case keyResource:
		line := "#EXT-X-KEY:METHOD=AES-128,URI=\"key/" + id + "\""
		if iv := resource.attributes["IV"]; iv != "" {
			line += ",IV=" + iv
		}
		return line
	case mapResource:
		// The HLS demuxer applies its allowed-extension safety check to maps
		// just like media segments, so retain an accepted fMP4 suffix.
		return "#EXT-X-MAP:URI=\"init/" + id + ".mp4\""
	default:
		return ""
	}
}

func (f *Feed) addSegment(segment *cachedSegment) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.segmentBySeq[segment.sequence]; exists {
		return
	}
	f.segments = append(f.segments, segment)
	f.segmentBySeq[segment.sequence] = segment
	f.bytes += int64(len(segment.body))
	f.lastSegmentAt = time.Now()
	f.lastFetchDelay = segment.fetchDelay
	for len(f.segments) > f.cacheSegments || (f.bytes > f.cacheBytes && len(f.segments) > 1) {
		oldest := f.segments[0]
		f.segments = f.segments[1:]
		delete(f.segmentBySeq, oldest.sequence)
		f.bytes -= int64(len(oldest.body))
	}
}

func (f *Feed) startServer() error {
	token, err := randomToken()
	if err != nil {
		return err
	}
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		return fmt.Errorf("listen for local HLS feed: %w", err)
	}
	server := &http.Server{Handler: f}
	f.mu.Lock()
	f.listener = listener
	f.server = server
	f.token = token
	f.mu.Unlock()
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			f.logger.Error("local HLS server failed", "error", err)
		}
	}()
	return nil
}

// ServeHTTP serves only the random local namespace generated for this feed.
func (f *Feed) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		response.Header().Set("Allow", http.MethodGet)
		http.Error(response, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	f.mu.RLock()
	token := f.token
	f.mu.RUnlock()
	prefix := "/" + token + "/"
	if !strings.HasPrefix(request.URL.Path, prefix) {
		http.NotFound(response, request)
		return
	}
	path := strings.TrimPrefix(request.URL.Path, prefix)
	switch {
	case path == "index.m3u8":
		f.servePlaylist(response)
	case strings.HasPrefix(path, "seg/"):
		name := strings.TrimPrefix(path, "seg/")
		sequence, err := strconv.ParseInt(strings.TrimSuffix(name, pathpkg.Ext(name)), 10, 64)
		if err != nil {
			http.NotFound(response, request)
			return
		}
		f.serveSegment(response, sequence)
	case strings.HasPrefix(path, "key/"):
		f.serveResource(response, strings.TrimPrefix(path, "key/"), keyResource)
	case strings.HasPrefix(path, "init/"):
		name := strings.TrimPrefix(path, "init/")
		f.serveResource(response, strings.TrimSuffix(name, pathpkg.Ext(name)), mapResource)
	default:
		http.NotFound(response, request)
	}
}

func (f *Feed) servePlaylist(response http.ResponseWriter) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if len(f.segments) == 0 {
		http.Error(response, "playlist warming up", http.StatusServiceUnavailable)
		return
	}
	var builder strings.Builder
	builder.WriteString("#EXTM3U\n")
	fmt.Fprintf(&builder, "#EXT-X-VERSION:%d\n", f.version)
	fmt.Fprintf(&builder, "#EXT-X-TARGETDURATION:%d\n", int(math.Ceil(f.targetDuration.Seconds())))
	fmt.Fprintf(&builder, "#EXT-X-MEDIA-SEQUENCE:%d\n", f.segments[0].sequence)
	previousKey, previousMap := "", ""
	for _, segment := range f.segments {
		if segment.keyLine != previousKey {
			if segment.keyLine == "" {
				builder.WriteString("#EXT-X-KEY:METHOD=NONE\n")
			} else {
				builder.WriteString(segment.keyLine)
				builder.WriteByte('\n')
			}
			previousKey = segment.keyLine
		}
		if segment.mapLine != previousMap && segment.mapLine != "" {
			builder.WriteString(segment.mapLine)
			builder.WriteByte('\n')
			previousMap = segment.mapLine
		}
		for _, tag := range segment.prefix {
			builder.WriteString(tag)
			builder.WriteByte('\n')
		}
		builder.WriteString(segment.durationLine)
		builder.WriteByte('\n')
		fmt.Fprintf(&builder, "seg/%d%s\n", segment.sequence, segment.extension)
	}
	if f.endList {
		builder.WriteString("#EXT-X-ENDLIST\n")
	}
	response.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
	response.Header().Set("Cache-Control", "no-store")
	_, _ = io.WriteString(response, builder.String())
}

func (f *Feed) serveSegment(response http.ResponseWriter, sequence int64) {
	f.mu.RLock()
	segment := f.segmentBySeq[sequence]
	f.mu.RUnlock()
	if segment == nil {
		http.NotFound(response, nil)
		return
	}
	response.Header().Set("Content-Type", "application/octet-stream")
	response.Header().Set("Content-Length", strconv.Itoa(len(segment.body)))
	_, _ = response.Write(segment.body)
}

func (f *Feed) serveResource(response http.ResponseWriter, id string, kind resourceKind) {
	f.mu.RLock()
	resource := f.resources[id]
	f.mu.RUnlock()
	if resource == nil || resource.kind != kind {
		http.NotFound(response, nil)
		return
	}
	response.Header().Set("Content-Type", "application/octet-stream")
	response.Header().Set("Content-Length", strconv.Itoa(len(resource.body)))
	_, _ = response.Write(resource.body)
}

func (f *Feed) get(parent context.Context, endpoint *url.URL, kind, byteRange string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		body, retryAfter, err := f.getOnce(parent, endpoint, kind, byteRange)
		if err == nil {
			return body, nil
		}
		lastErr = err
		if errors.Is(err, ErrPermanent) || !retryableRequestError(err) || attempt == 2 {
			return nil, err
		}
		f.mu.Lock()
		f.retries++
		f.mu.Unlock()
		if err := waitForRetry(parent, retryDelay(attempt, retryAfter)); err != nil {
			return nil, fmt.Errorf("%w: %v", lastErr, err)
		}
	}
	return nil, lastErr
}

func (f *Feed) getOnce(parent context.Context, endpoint *url.URL, kind, byteRange string) ([]byte, time.Duration, error) {
	timeout := defaultConnectTimeout
	f.mu.RLock()
	if f.targetDuration > 0 {
		timeout = 2*f.targetDuration + 5*time.Second
	}
	f.mu.RUnlock()
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, 0, fmt.Errorf("create %s request: %w", kind, err)
	}
	applyBrowserHeaders(request, f.sourceURL, kind)
	if byteRange != "" {
		parsed, err := hlsRange(byteRange)
		if err != nil {
			return nil, 0, err
		}
		request.Header.Set("Range", parsed)
	}
	response, err := f.client.Do(request)
	if err != nil {
		return nil, 0, fmt.Errorf("request %s: %w", kind, err)
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		err := statusError{
			statusCode: response.StatusCode,
			status:     response.Status,
			retryAfter: parseRetryAfter(response.Header.Get("Retry-After")),
		}
		// A playlist's 4xx is a bad URL or authentication setup, not a
		// condition retries can repair. Segment 4xx is also not retried; a
		// live edge can legitimately reference a not-yet-published segment,
		// but the next playlist reload supplies its replacement.
		if response.StatusCode >= http.StatusBadRequest && response.StatusCode < http.StatusInternalServerError &&
			response.StatusCode != http.StatusRequestTimeout && response.StatusCode != http.StatusTooManyRequests {
			return nil, 0, fmt.Errorf("%w: %w", ErrPermanent, err)
		}
		return nil, err.retryAfter, err
	}
	body, err := decompressResponse(response)
	if err != nil {
		return nil, 0, fmt.Errorf("read %s response: %w", kind, err)
	}
	return body, 0, nil
}

func retryableRequestError(err error) bool {
	var status statusError
	if errors.As(err, &status) {
		return status.statusCode >= http.StatusInternalServerError || status.statusCode == http.StatusRequestTimeout || status.statusCode == http.StatusTooManyRequests
	}
	return true
}

func retryDelay(attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		return retryAfter
	}
	maximum := 250 * time.Millisecond * time.Duration(1<<attempt)
	return time.Duration(mathrand.Float64() * float64(maximum))
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func parseRetryAfter(value string) time.Duration {
	seconds, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

func hlsRange(value string) (string, error) {
	parts := strings.Split(value, "@")
	if len(parts) > 2 || parts[0] == "" {
		return "", fmt.Errorf("%w: invalid HLS byte range %q", ErrPermanent, value)
	}
	length, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || length <= 0 || len(parts) != 2 {
		// Implicit offsets depend on preceding byte ranges. Supporting them
		// needs playlist-local state, so fail rather than fetch the wrong data.
		return "", fmt.Errorf("%w: unsupported HLS byte range %q", ErrPermanent, value)
	}
	offset, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || offset < 0 {
		return "", fmt.Errorf("%w: invalid HLS byte range %q", ErrPermanent, value)
	}
	return fmt.Sprintf("bytes=%d-%d", offset, offset+length-1), nil
}

type statusError struct {
	statusCode int
	status     string
	retryAfter time.Duration
}

func (e statusError) Error() string { return "upstream returned " + e.status }

func randomToken() (string, error) {
	value := make([]byte, 24)
	if _, err := rand.Read(value); err != nil {
		return "", fmt.Errorf("generate local HLS token: %w", err)
	}
	return hex.EncodeToString(value), nil
}

func newBrowserClient() (*http.Client, error) {
	return newBrowserClientWithRootCAs(nil)
}

func newBrowserClientWithRootCAs(rootCAs *x509.CertPool) (*http.Client, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("create HLS cookie jar: %w", err)
	}
	sessionCache := utlsSessionCache()
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: defaultConnectTimeout, KeepAlive: 30 * time.Second}).DialContext,
		DialTLSContext:        (browserTLSDialer{rootCAs: rootCAs, sessionCache: sessionCache}).dialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          4,
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   defaultConnectTimeout,
		ResponseHeaderTimeout: defaultConnectTimeout,
		// This config is used only for HTTPS connections established through a
		// proxy; direct HTTPS connections use browserTLSDialer above.
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			NextProtos: []string{"h2", "http/1.1"},
		},
	}
	return &http.Client{Transport: transport, Jar: jar}, nil
}

func applyBrowserHeaders(request *http.Request, origin *url.URL, kind string) {
	const chromeMajor = "131"
	request.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/"+chromeMajor+".0.0.0 Safari/537.36")
	request.Header.Set("sec-ch-ua", `"Google Chrome";v="`+chromeMajor+`", "Chromium";v="`+chromeMajor+`", "Not_A Brand";v="24"`)
	request.Header.Set("sec-ch-ua-mobile", "?0")
	request.Header.Set("sec-ch-ua-platform", `"Windows"`)
	request.Header.Set("Accept", "*/*")
	request.Header.Set("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
	request.Header.Set("Accept-Encoding", "gzip, deflate")
	request.Header.Set("Sec-Fetch-Mode", "cors")
	request.Header.Set("Sec-Fetch-Dest", "empty")
	request.Header.Set("Priority", "u=1, i")
	if sameOrigin(request.URL, origin) {
		request.Header.Set("Sec-Fetch-Site", "same-origin")
	} else {
		request.Header.Set("Sec-Fetch-Site", "cross-site")
	}
	if origin != nil {
		request.Header.Set("Referer", origin.Scheme+"://"+origin.Host+"/")
	}
	if kind == "playlist" {
		request.Header.Set("Accept", "application/vnd.apple.mpegurl, application/x-mpegURL, */*")
	}
}

func sameOrigin(first, second *url.URL) bool {
	return first != nil && second != nil && first.Scheme == second.Scheme && first.Host == second.Host
}

func decompressResponse(response *http.Response) ([]byte, error) {
	var reader io.Reader = response.Body
	switch strings.ToLower(strings.TrimSpace(response.Header.Get("Content-Encoding"))) {
	case "", "identity":
	case "gzip":
		gzipReader, err := gzip.NewReader(response.Body)
		if err != nil {
			return nil, err
		}
		defer gzipReader.Close()
		reader = gzipReader
	case "deflate":
		zlibReader, err := zlib.NewReader(response.Body)
		if err != nil {
			return nil, err
		}
		defer zlibReader.Close()
		reader = zlibReader
	default:
		return nil, fmt.Errorf("unsupported content encoding %q", response.Header.Get("Content-Encoding"))
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	return body, nil
}

var httpURLPattern = regexp.MustCompile(`https?://[^\t\r\n\v\f <>"']+`)

// redactURL removes signed queries both when the string is a URL and when a
// net/http error embeds a URL in prose. Origin errors are safe to log only
// after this pass: HLS CDNs commonly put bearer-like signatures in queries.
func redactURL(value string) string {
	return httpURLPattern.ReplaceAllStringFunc(value, func(candidate string) string {
		parsed, err := url.Parse(candidate)
		if err != nil || parsed.RawQuery == "" {
			return candidate
		}
		parsed.RawQuery = "[REDACTED]"
		return parsed.String()
	})
}
