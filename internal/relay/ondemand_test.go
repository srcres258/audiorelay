package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/srcres258/audiorelay/internal/config"
	"github.com/srcres258/audiorelay/internal/hlsfetch"
	"github.com/srcres258/audiorelay/internal/pipeline"
)

func newOnDemandStatusServer(t *testing.T, initial int) (*httptest.Server, func(int)) {
	t.Helper()
	var mu sync.Mutex
	count := initial
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			w.WriteHeader(http.StatusOK)
			_, _ = io.Copy(io.Discard, r.Body)
		case http.MethodGet:
			mu.Lock()
			current := count
			mu.Unlock()
			if r.URL.Path == "/status-json.xsl" {
				fmt.Fprintf(w, `{"icestats":{"source":{"mount":"/tv.opus","listeners":%d}}}`, current)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	return server, func(value int) {
		mu.Lock()
		count = value
		mu.Unlock()
	}
}

func onDemandTestConfig(t *testing.T, server *httptest.Server) (config.Config, string) {
	t.Helper()
	parsed, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return config.Config{
		Input:                "http://upstream.example/live.m3u8",
		Output:               fmt.Sprintf("icecast://source:secret@%s/tv.opus", parsed.Host),
		Bitrate:              "32k",
		Channels:             2,
		SampleRate:           48000,
		LogLevel:             config.DefaultLogLevel,
		IcecastStatusURL:     server.URL + "/status-json.xsl",
		IdleStopDelay:        35 * time.Millisecond,
		ListenerPollInterval: 5 * time.Millisecond,
	}, parsed.Host
}

func TestRunOnDemandFailsOnNonHLSHTTPInput(t *testing.T) {
	t.Parallel()

	server, _ := newOnDemandStatusServer(t, 1)
	cfg, _ := onDemandTestConfig(t, server)
	calls := make([]string, 0, 4)
	var mu sync.Mutex
	backend := &onDemandFakeBackend{calls: &calls, mu: &mu}
	feed := &fakeInputFeed{startErr: hlsfetch.ErrNotHLS}
	relay, err := newWithPolicyAndLoggerAndFeedFactory(cfg, backend, testPolicy(), slog.Default(), func(string, *slog.Logger) (inputFeed, error) {
		return feed, nil
	})
	if err != nil {
		t.Fatalf("new relay: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- relay.runOnDemand(ctx, backend) }()

	select {
	case err := <-result:
		if !errors.Is(err, pipeline.ErrPermanent) {
			t.Fatalf("runOnDemand() error = %v, want pipeline.ErrPermanent", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runOnDemand() did not fail on a permanent non-HLS HTTP input")
	}

	mu.Lock()
	gotCalls := append([]string(nil), calls...)
	mu.Unlock()
	for _, call := range gotCalls {
		if call == "active" {
			t.Fatalf("backend calls = %v, want no active pipeline", gotCalls)
		}
	}
	if got := feed.stopCount(); got != 1 {
		t.Errorf("feed Stop() calls = %d, want 1", got)
	}
}

func TestRunOnDemandFailsOnPermanentActiveFailure(t *testing.T) {
	t.Parallel()

	server, _ := newOnDemandStatusServer(t, 1)
	cfg, _ := onDemandTestConfig(t, server)
	calls := make([]string, 0, 4)
	var mu sync.Mutex
	backend := &onDemandFakeBackend{
		calls:         &calls,
		mu:            &mu,
		activeWaitErr: fmt.Errorf("%w: rejected stream", pipeline.ErrPermanent),
	}
	feed := &fakeInputFeed{url: "http://127.0.0.1:12345/feed/index.m3u8"}
	relay, err := newWithPolicyAndLoggerAndFeedFactory(cfg, backend, testPolicy(), slog.Default(), func(string, *slog.Logger) (inputFeed, error) {
		return feed, nil
	})
	if err != nil {
		t.Fatalf("new relay: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- relay.runOnDemand(ctx, backend) }()

	select {
	case err := <-result:
		if !errors.Is(err, pipeline.ErrPermanent) {
			t.Fatalf("runOnDemand() error = %v, want pipeline.ErrPermanent", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runOnDemand() did not fail on a permanent active pipeline failure")
	}
	if got := feed.stopCount(); got != 1 {
		t.Errorf("feed Stop() calls = %d, want 1", got)
	}
}

func TestStartOnDemandActiveRejectsNonHLSHTTPInput(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	backend := &onDemandFakeBackend{calls: new([]string), mu: new(sync.Mutex)}
	feed := &fakeInputFeed{startErr: hlsfetch.ErrNotHLS}
	relay, err := newWithPolicyAndLoggerAndFeedFactory(cfg, backend, testPolicy(), slog.Default(), func(string, *slog.Logger) (inputFeed, error) {
		return feed, nil
	})
	if err != nil {
		t.Fatalf("new relay: %v", err)
	}
	source, err := pipeline.NewIcecastSource(cfg.Output)
	if err != nil {
		t.Fatalf("new source: %v", err)
	}
	spec := pipeline.Spec{Output: cfg.Output, Bitrate: cfg.Bitrate, Channels: cfg.Channels, SampleRate: cfg.SampleRate}
	var active pipeline.Pipeline
	var currentFeed inputFeed

	err = relay.startOnDemandActive(context.Background(), backend, source, &spec, &currentFeed, &active)
	if !errors.Is(err, pipeline.ErrPermanent) {
		t.Fatalf("startOnDemandActive() error = %v, want pipeline.ErrPermanent", err)
	}
	if active != nil {
		t.Fatal("startOnDemandActive() returned an active pipeline")
	}
	if currentFeed != nil {
		t.Fatal("startOnDemandActive() retained a failed feed")
	}
	if got := feed.stopCount(); got != 1 {
		t.Errorf("feed Stop() calls = %d, want 1", got)
	}
}

func TestRunOnDemandStopsAfterIdleGraceAndWakesAgain(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	listeners := 0
	calls := make([]string, 0, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			w.WriteHeader(http.StatusOK)
			_, _ = io.Copy(io.Discard, r.Body)
		case http.MethodGet:
			mu.Lock()
			count := listeners
			mu.Unlock()
			if r.URL.Path == "/status-json.xsl" {
				fmt.Fprintf(w, `{"icestats":{"source":{"mount":"/tv.opus","listeners":%d}}}`, count)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		Input:                "http://upstream.example/live.m3u8",
		Output:               fmt.Sprintf("icecast://source:secret@%s/tv.opus", serverURL.Host),
		Bitrate:              "32k",
		Channels:             2,
		SampleRate:           48000,
		LogLevel:             config.DefaultLogLevel,
		IcecastStatusURL:     server.URL + "/status-json.xsl",
		IdleStopDelay:        35 * time.Millisecond,
		ListenerPollInterval: 5 * time.Millisecond,
	}
	backend := &onDemandFakeBackend{calls: &calls, mu: &mu}
	feed := &fakeInputFeed{url: "http://127.0.0.1:12345/feed/index.m3u8"}
	relay, err := newWithPolicyAndLoggerAndFeedFactory(cfg, backend, restartPolicy{
		initialBackoff:    time.Millisecond,
		maxBackoff:        2 * time.Millisecond,
		backoffResetAfter: time.Second,
		stopTimeout:       time.Second,
	}, slog.Default(), func(string, *slog.Logger) (inputFeed, error) {
		return feed, nil
	})
	if err != nil {
		t.Fatalf("new relay: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- relay.runOnDemand(ctx, backend) }()

	waitFor := func(want string, occurrence int) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			seen := 0
			for _, call := range calls {
				if call == want {
					seen++
				}
			}
			mu.Unlock()
			if seen >= occurrence {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("did not observe backend call %q occurrence %d; calls=%v", want, occurrence, calls)
	}

	waitFor("silence", 1)
	mu.Lock()
	listeners = 1
	mu.Unlock()
	waitFor("active", 1)
	mu.Lock()
	listeners = 0
	mu.Unlock()
	waitFor("silence", 2)

	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("runOnDemand() error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runOnDemand() did not stop")
	}
	if feed.startCount() == 0 || feed.stopCount() == 0 {
		t.Errorf("feed lifecycle = starts %d, stops %d; want both nonzero", feed.startCount(), feed.stopCount())
	}
}

func TestRunOnDemandReconnectsMissingMount(t *testing.T) {
	var mu sync.Mutex
	present := true
	uploads := 0
	statusReads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			mu.Lock()
			uploads++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = io.Copy(io.Discard, r.Body)
		case http.MethodGet:
			mu.Lock()
			statusReads++
			visible := present
			mu.Unlock()
			if visible {
				fmt.Fprint(w, `{"icestats":{"source":{"mount":"/tv.opus","listeners":0}}}`)
			} else {
				fmt.Fprint(w, `{"icestats":{}}`)
			}
		}
	}))
	defer server.Close()
	cfg, _ := onDemandTestConfig(t, server)
	calls := []string{}
	backend := &onDemandFakeBackend{calls: &calls, mu: &mu}
	r, err := newWithPolicy(cfg, backend, testPolicy())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- r.runOnDemand(ctx, backend) }()
	waitForUploads := func(want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			got := uploads
			mu.Unlock()
			if got >= want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("source uploads did not reach %d", want)
	}
	waitForUploads(1)
	// Ensure a successful status poll has seen the mount before removing it.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		seen := statusReads > 1
		mu.Unlock()
		if seen {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	if statusReads < 2 {
		mu.Unlock()
		t.Fatal("status was not polled")
	}
	present = false
	mu.Unlock()
	waitForUploads(2)
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("runOnDemand() = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("relay did not stop")
	}
}

type healthFeed struct {
	fakeInputFeed
	stats hlsfetch.Stats
}

func (f *healthFeed) Stats() hlsfetch.Stats { return f.stats }

func TestRunOnDemandRestartsStaleHLSFeed(t *testing.T) {
	server, _ := newOnDemandStatusServer(t, 1)
	cfg, _ := onDemandTestConfig(t, server)
	var mu sync.Mutex
	calls := []string{}
	backend := &onDemandFakeBackend{calls: &calls, mu: &mu}
	stale := &healthFeed{fakeInputFeed: fakeInputFeed{url: "http://127.0.0.1:12345/first/index.m3u8"}, stats: hlsfetch.Stats{TargetDuration: time.Second, LastSegmentAt: time.Now().Add(-time.Minute)}}
	fresh := &healthFeed{fakeInputFeed: fakeInputFeed{url: "http://127.0.0.1:12345/second/index.m3u8"}, stats: hlsfetch.Stats{TargetDuration: time.Second, LastSegmentAt: time.Now()}}
	feeds := 0
	r, err := newWithPolicyAndLoggerAndFeedFactory(cfg, backend, testPolicy(), slog.Default(), func(string, *slog.Logger) (inputFeed, error) {
		mu.Lock()
		defer mu.Unlock()
		feeds++
		if feeds == 1 {
			return stale, nil
		}
		return fresh, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- r.runOnDemand(ctx, backend) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fresh.startCount() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("runOnDemand() = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("relay did not stop")
	}
	if stale.stopCount() != 1 || fresh.startCount() != 1 {
		t.Errorf("stale feed stops = %d, fresh feed starts = %d; want 1 each", stale.stopCount(), fresh.startCount())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) < 4 { // silence, active, silence, active
		t.Errorf("backend calls = %v, want active restart through silence", calls)
	}
}

func TestStaleFeedThreshold(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name  string
		stats hlsfetch.Stats
		stale bool
		limit time.Duration
	}{
		{"no stats", hlsfetch.Stats{}, false, 15 * time.Second},
		{"brief gap", hlsfetch.Stats{TargetDuration: 2 * time.Second, LastSegmentAt: now.Add(-10 * time.Second)}, false, 15 * time.Second},
		{"long gap", hlsfetch.Stats{TargetDuration: 2 * time.Second, LastSegmentAt: now.Add(-16 * time.Second)}, true, 15 * time.Second},
		{"long segment", hlsfetch.Stats{TargetDuration: 10 * time.Second, LastSegmentAt: now.Add(-20 * time.Second)}, false, 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stale, _, limit := staleFeed(tc.stats, now)
			if stale != tc.stale || limit != tc.limit {
				t.Errorf("staleFeed() = %v, %v; want %v, %v", stale, limit, tc.stale, tc.limit)
			}
		})
	}
}

type onDemandFakeBackend struct {
	calls         *[]string
	mu            *sync.Mutex
	activeWaitErr error
}

func (b *onDemandFakeBackend) New(pipeline.Spec) (pipeline.Pipeline, error) {
	return nil, fmt.Errorf("unexpected always-on backend call")
}

func (b *onDemandFakeBackend) NewWithPublisher(_ pipeline.Spec, _ pipeline.Publisher) (pipeline.Pipeline, error) {
	b.mu.Lock()
	*b.calls = append(*b.calls, "active")
	b.mu.Unlock()
	p := newBlockingPipeline()
	p.waitErr = b.activeWaitErr
	return p, nil
}

func (b *onDemandFakeBackend) NewSilenceWithPublisher(_ pipeline.Spec, _ pipeline.Publisher) (pipeline.Pipeline, error) {
	b.mu.Lock()
	*b.calls = append(*b.calls, "silence")
	b.mu.Unlock()
	return newBlockingPipeline(), nil
}

var _ pipeline.Backend = (*onDemandFakeBackend)(nil)
var _ onDemandBackend = (*onDemandFakeBackend)(nil)
