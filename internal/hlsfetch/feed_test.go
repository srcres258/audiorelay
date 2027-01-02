package hlsfetch

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBrowserClientUsesChromeTLSAndHTTP2(t *testing.T) {
	t.Parallel()

	var hello *tls.ClientHelloInfo
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("HTTP protocol = %s, want HTTP/2", r.Proto)
		}
		if r.TLS == nil || r.TLS.NegotiatedProtocol != "h2" {
			t.Errorf("negotiated protocol = %v, want h2", r.TLS)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			hello = info
			return nil, nil
		},
	}
	server.StartTLS()
	defer server.Close()

	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client, err := newBrowserClientWithRootCAs(roots)
	if err != nil {
		t.Fatalf("newBrowserClientWithRootCAs() error = %v", err)
	}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("client.Get() error = %v", err)
	}
	response.Body.Close()

	if hello == nil {
		t.Fatal("server did not receive ClientHello information")
	}
	if !hasGREASECipher(hello.CipherSuites) {
		t.Errorf("ClientHello cipher suites = %v, want a GREASE value", hello.CipherSuites)
	}
}

func hasGREASECipher(ciphers []uint16) bool {
	for _, cipher := range ciphers {
		if cipher&0x0f0f == 0x0a0a {
			return true
		}
	}
	return false
}

func TestParsePlaylistSelectsVariantAndParsesMedia(t *testing.T) {
	t.Parallel()
	origin, err := url.Parse("https://example.test/live/master.m3u8")
	if err != nil {
		t.Fatal(err)
	}
	master := []byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=64000\naudio/index.m3u8\n")
	playlist, variant, err := parsePlaylist(master, origin)
	if err != nil {
		t.Fatalf("parse master: %v", err)
	}
	if playlist != nil || variant == nil || variant.String() != "https://example.test/live/audio/index.m3u8" {
		t.Fatalf("master result = playlist:%#v variant:%v", playlist, variant)
	}

	media := []byte("#EXTM3U\n#EXT-X-VERSION:6\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:41\n#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\",IV=0x01\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXT-X-DISCONTINUITY\n#EXTINF:2.0,\nsegment.m4s\n")
	playlist, variant, err = parsePlaylist(media, variant)
	if err != nil {
		t.Fatalf("parse media: %v", err)
	}
	if variant != nil {
		t.Fatalf("media variant = %v, want nil", variant)
	}
	if playlist.version != 6 || playlist.targetDuration != 2*time.Second || len(playlist.segments) != 1 {
		t.Fatalf("playlist = %#v", playlist)
	}
	segment := playlist.segments[0]
	if segment.sequence != 41 || segment.uri.String() != "https://example.test/live/audio/segment.m4s" {
		t.Fatalf("segment = %#v", segment)
	}
	if segment.key == nil || segment.key.uri.String() != "https://example.test/live/audio/key.bin" {
		t.Fatalf("key = %#v", segment.key)
	}
	if segment.initialization == nil || segment.initialization.uri.String() != "https://example.test/live/audio/init.mp4" {
		t.Fatalf("map = %#v", segment.initialization)
	}
	if got := strings.Join(segment.prefix, ","); got != "#EXT-X-DISCONTINUITY" {
		t.Fatalf("segment prefix = %q", got)
	}
}

func TestParsePlaylistRejectsUnsupportedFeatures(t *testing.T) {
	t.Parallel()
	origin, _ := url.Parse("https://example.test/live.m3u8")
	for _, feature := range []string{"#EXT-X-PART:DURATION=0.5,URI=\"a.m4s\"", "#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"key\""} {
		t.Run(feature, func(t *testing.T) {
			_, _, err := parsePlaylist([]byte("#EXTM3U\n#EXT-X-TARGETDURATION:2\n"+feature+"\n#EXTINF:2,\na.ts\n"), origin)
			if err == nil || !strings.Contains(err.Error(), ErrPermanent.Error()) {
				t.Fatalf("parse error = %v, want permanent error", err)
			}
		})
	}
}

func TestFeedServesOnlyCompleteCachedSegmentsAndBrowserHeaders(t *testing.T) {
	var mu sync.Mutex
	var requests []*http.Request
	origin := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		mu.Lock()
		requests = append(requests, request.Clone(request.Context()))
		mu.Unlock()
		switch request.URL.Path {
		case "/live.m3u8":
			response.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			_, _ = io.WriteString(response, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:10\n#EXTINF:2,\nfirst.ts\n#EXTINF:2,\nsecond.ts\n#EXT-X-ENDLIST\n")
		case "/first.ts":
			_, _ = response.Write([]byte("first complete segment"))
		case "/second.ts":
			_, _ = response.Write([]byte("second complete segment"))
		default:
			http.NotFound(response, request)
		}
	}))
	defer origin.Close()

	feed, err := New(origin.URL+"/live.m3u8", Options{CacheSegments: 15})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	playlistURL, err := feed.Start(context.Background())
	if err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := feed.Stop(ctx); err != nil {
			t.Errorf("Stop() error = %v", err)
		}
	}()

	response, err := http.Get(playlistURL)
	if err != nil {
		t.Fatalf("GET local playlist: %v", err)
	}
	playlist, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("local playlist status = %s: %s", response.Status, playlist)
	}
	text := string(playlist)
	for _, want := range []string{"#EXT-X-MEDIA-SEQUENCE:10", "seg/10", "seg/11"} {
		if !strings.Contains(text, want) {
			t.Errorf("local playlist missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "first.ts") || strings.Contains(text, origin.URL) {
		t.Errorf("local playlist leaks origin URI:\n%s", text)
	}

	localSegmentURL := strings.TrimSuffix(playlistURL, "index.m3u8") + "seg/10.ts"
	response, err = http.Get(localSegmentURL)
	if err != nil {
		t.Fatalf("GET local segment: %v", err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || string(body) != "first complete segment" {
		t.Fatalf("local segment = %s %q", response.Status, body)
	}
	response, err = http.Get(strings.TrimSuffix(playlistURL, "index.m3u8") + "seg/999.ts")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Errorf("missing local segment status = %s, want 404", response.Status)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 3 {
		t.Fatalf("origin request count = %d, want 3", len(requests))
	}
	for _, request := range requests {
		if !strings.Contains(request.Header.Get("User-Agent"), "Windows NT 10.0") {
			t.Errorf("User-Agent = %q, want Windows Chrome profile", request.Header.Get("User-Agent"))
		}
		if request.Header.Get("sec-ch-ua-platform") != `"Windows"` {
			t.Errorf("sec-ch-ua-platform = %q", request.Header.Get("sec-ch-ua-platform"))
		}
		if request.Header.Get("Accept-Language") != "zh-CN,zh;q=0.9,en;q=0.8" {
			t.Errorf("Accept-Language = %q", request.Header.Get("Accept-Language"))
		}
		if request.Header.Get("Referer") != origin.URL+"/" {
			t.Errorf("Referer = %q, want origin root", request.Header.Get("Referer"))
		}
	}
	if got := feed.Stats(); got.CachedSegments != 2 || got.CachedBytes == 0 {
		t.Errorf("Stats() = %#v, want two non-empty cached segments", got)
	}
}

func TestFeedTracksLastNewSegmentAcrossUnchangedReloads(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/live.m3u8" {
			fmt.Fprint(w, "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:1\n#EXTINF:1,\nsegment.ts\n")
			return
		}
		_, _ = w.Write([]byte("media"))
	}))
	defer origin.Close()
	feed, err := New(origin.URL+"/live.m3u8", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := feed.refresh(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	first := feed.Stats().LastSegmentAt
	if first.IsZero() {
		t.Fatal("new cached segment did not update LastSegmentAt")
	}
	if err := feed.refresh(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	stats := feed.Stats()
	if !stats.LastSegmentAt.Equal(first) || stats.Reloads != 2 {
		t.Errorf("unchanged reload changed media freshness: %+v", stats)
	}
}

func TestFeedRetainsLocalPlaylistAcrossOriginOutage(t *testing.T) {
	var mu sync.Mutex
	available := true
	origin := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if !available {
			http.Error(response, "upstream outage", http.StatusServiceUnavailable)
			return
		}
		switch request.URL.Path {
		case "/live.m3u8":
			_, _ = io.WriteString(response, "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:7\n#EXTINF:1,\nsegment.ts\n")
		case "/segment.ts":
			_, _ = response.Write([]byte("complete cached segment"))
		default:
			http.NotFound(response, request)
		}
	}))
	defer origin.Close()

	feed, err := New(origin.URL+"/live.m3u8", Options{})
	if err != nil {
		t.Fatal(err)
	}
	playlistURL, err := feed.Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = feed.Stop(ctx)
	}()

	mu.Lock()
	available = false
	mu.Unlock()
	// Wait past at least one jittered target-duration reload. The origin can
	// fail, but the local server must continue serving the last complete view.
	time.Sleep(1200 * time.Millisecond)
	response, err := http.Get(playlistURL)
	if err != nil {
		t.Fatal(err)
	}
	playlist, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || !strings.Contains(string(playlist), "seg/7.ts") {
		t.Fatalf("local playlist during outage = %s %q", response.Status, playlist)
	}
	response, err = http.Get(strings.TrimSuffix(playlistURL, "index.m3u8") + "seg/7.ts")
	if err != nil {
		t.Fatal(err)
	}
	segment, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || string(segment) != "complete cached segment" {
		t.Fatalf("local segment during outage = %s %q", response.Status, segment)
	}
	if feed.Stats().Retries == 0 {
		t.Error("outage did not record a fetch retry")
	}
}

func TestFeedClassifiesInitialPlaylistAuthorizationFailureAsPermanent(t *testing.T) {
	t.Parallel()
	origin := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		http.Error(response, "forbidden", http.StatusForbidden)
	}))
	defer origin.Close()
	feed, err := New(origin.URL+"/live.m3u8", Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = feed.Start(context.Background())
	if err == nil || !errors.Is(err, ErrPermanent) {
		t.Errorf("Start() error = %v, want ErrPermanent", err)
	}
}

func TestFeedRetriesTemporaryOriginError(t *testing.T) {
	var requests int
	origin := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		requests++
		if requests == 1 {
			response.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(response, "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXTINF:2,\nsegment.ts\n#EXT-X-ENDLIST\n")
	}))
	defer origin.Close()

	feed, err := New(origin.URL+"/live.m3u8", Options{})
	if err != nil {
		t.Fatal(err)
	}
	body, err := feed.get(context.Background(), feed.sourceURL, "playlist", "")
	if err != nil {
		t.Fatalf("get() error = %v", err)
	}
	if !strings.Contains(string(body), "#EXTM3U") {
		t.Fatalf("response = %q", body)
	}
	if requests != 2 || feed.Stats().Retries != 1 {
		t.Errorf("requests/retries = %d/%d, want 2/1", requests, feed.Stats().Retries)
	}
}

func TestRedactURLRemovesQueryFromEmbeddedHTTPError(t *testing.T) {
	t.Parallel()
	got := redactURL(`request segment: Get "https://cdn.example/live.ts?token=secret&expires=1": EOF`)
	if strings.Contains(got, "secret") || !strings.Contains(got, "[REDACTED]") {
		t.Errorf("redactURL() = %q", got)
	}
}

func TestLocalResourceLinePreservesAESInitializationVector(t *testing.T) {
	t.Parallel()
	resource := &upstreamResource{
		kind:       keyResource,
		attributes: map[string]string{"IV": "0x001122"},
	}
	if got, want := localResourceLine(resource, "1"), `#EXT-X-KEY:METHOD=AES-128,URI="key/1",IV=0x001122`; got != want {
		t.Errorf("localResourceLine() = %q, want %q", got, want)
	}
	if got, want := localResourceLine(&upstreamResource{kind: mapResource}, "2"), `#EXT-X-MAP:URI="init/2.mp4"`; got != want {
		t.Errorf("localResourceLine(map) = %q, want %q", got, want)
	}
}

func TestHLSRangeRejectsImplicitOffset(t *testing.T) {
	t.Parallel()
	if _, err := hlsRange("100"); err == nil {
		t.Fatal("hlsRange implicit offset error = nil, want permanent error")
	}
	got, err := hlsRange("100@20")
	if err != nil || got != "bytes=20-119" {
		t.Fatalf("hlsRange = %q, %v", got, err)
	}
}
