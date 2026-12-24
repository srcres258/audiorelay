package relay

import (
	"context"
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
	"github.com/srcres258/audiorelay/internal/pipeline"
)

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

type onDemandFakeBackend struct {
	calls *[]string
	mu    *sync.Mutex
}

func (b *onDemandFakeBackend) New(pipeline.Spec) (pipeline.Pipeline, error) {
	return nil, fmt.Errorf("unexpected always-on backend call")
}

func (b *onDemandFakeBackend) NewWithPublisher(_ pipeline.Spec, _ pipeline.Publisher) (pipeline.Pipeline, error) {
	b.mu.Lock()
	*b.calls = append(*b.calls, "active")
	b.mu.Unlock()
	return newBlockingPipeline(), nil
}

func (b *onDemandFakeBackend) NewSilenceWithPublisher(_ pipeline.Spec, _ pipeline.Publisher) (pipeline.Pipeline, error) {
	b.mu.Lock()
	*b.calls = append(*b.calls, "silence")
	b.mu.Unlock()
	return newBlockingPipeline(), nil
}

var _ pipeline.Backend = (*onDemandFakeBackend)(nil)
var _ onDemandBackend = (*onDemandFakeBackend)(nil)
