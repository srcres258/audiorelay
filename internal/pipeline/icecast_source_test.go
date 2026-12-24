package pipeline

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"
)

func TestSourceMuxSwitchesProducers(t *testing.T) {
	t.Parallel()

	mux := newSourceMux()
	first := strings.Repeat("silence", 1024)
	generation, firstDone := mux.attach(context.Background(), io.NopCloser(strings.NewReader(first)))
	gotFirst := make([]byte, len(first))
	if _, err := io.ReadFull(mux, gotFirst); err != nil {
		t.Fatalf("read first producer: %v", err)
	}
	<-firstDone
	mux.detach(generation)
	if string(gotFirst) != first {
		t.Errorf("first producer = %q, want %q", string(gotFirst), first)
	}

	second := strings.Repeat("real-audio", 1024)
	generation, secondDone := mux.attach(context.Background(), io.NopCloser(strings.NewReader(second)))
	gotSecond := make([]byte, len(second))
	if _, err := io.ReadFull(mux, gotSecond); err != nil {
		t.Fatalf("read second producer: %v", err)
	}
	<-secondDone
	mux.detach(generation)
	if string(gotSecond) != second {
		t.Errorf("second producer = %q, want %q", string(gotSecond), second)
	}
}

func TestIcecastSourceRejectsMissingPassword(t *testing.T) {
	t.Parallel()

	for _, output := range []string{
		"icecast://source@example.com/live.opus",
		"icecast://example.com/live.opus",
		"https://source:secret@example.com/live.opus",
	} {
		if _, err := NewIcecastSource(output); err == nil {
			t.Errorf("NewIcecastSource(%q) error = nil, want error", output)
		}
	}
}

func TestIcecastSourceAcceptsPersistentOutput(t *testing.T) {
	t.Parallel()

	serverURL, err := url.Parse("http://localhost:8000")
	if err != nil {
		t.Fatal(err)
	}
	source, err := NewIcecastSource(fmt.Sprintf("icecast://source:secret@%s/live.opus", serverURL.Host))
	if err != nil {
		t.Fatalf("NewIcecastSource() error = %v", err)
	}
	if source.endpoint != "http://localhost:8000/live.opus" {
		t.Errorf("endpoint = %q, want normalized HTTP endpoint", source.endpoint)
	}
}
