package pipeline

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestIcecastListenerMonitorDerivesStatusURL(t *testing.T) {
	monitor, err := NewIcecastListenerMonitor("icecast://source:secret@localhost:8000/tv.opus", "")
	if err != nil {
		t.Fatalf("NewIcecastListenerMonitor() error = %v", err)
	}
	if monitor.url != "http://localhost:8000/status-json.xsl" {
		t.Errorf("status URL = %q, want derived status endpoint", monitor.url)
	}
	if monitor.mount != "/tv.opus" {
		t.Errorf("mount = %q, want /tv.opus", monitor.mount)
	}
}

func TestIcecastListenerMonitorReadsMatchingMount(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q, want application/json", got)
		}
		fmt.Fprint(w, `{"icestats":{"source":[{"mount":"/other.opus","listeners":9},{"mount":"/tv.opus","listeners":3}]}}`)
	}))
	defer server.Close()

	monitor, err := NewIcecastListenerMonitor("icecast://source:secret@localhost:8000/tv.opus", server.URL+"/status-json.xsl")
	if err != nil {
		t.Fatalf("NewIcecastListenerMonitor() error = %v", err)
	}
	got, err := monitor.ListenerCount(context.Background())
	if err != nil {
		t.Fatalf("ListenerCount() error = %v", err)
	}
	if got != 3 {
		t.Errorf("ListenerCount() = %d, want 3", got)
	}
}

func TestIcecastListenerMonitorTreatsMissingMountAsZero(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"icestats":{"source":{"mount":"/other.opus","listeners":4}}}`)
	}))
	defer server.Close()

	monitor, err := NewIcecastListenerMonitor("icecast://source:secret@localhost:8000/tv.opus", server.URL)
	if err != nil {
		t.Fatalf("NewIcecastListenerMonitor() error = %v", err)
	}
	got, err := monitor.ListenerCount(context.Background())
	if err != nil {
		t.Fatalf("ListenerCount() error = %v", err)
	}
	if got != 0 {
		t.Errorf("ListenerCount() = %d, want 0", got)
	}
}

func TestIcecastListenerMonitorRejectsNonJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, strings.Repeat("not json", 1))
	}))
	defer server.Close()

	monitor, err := NewIcecastListenerMonitor("icecast://source:secret@localhost:8000/tv.opus", server.URL)
	if err != nil {
		t.Fatalf("NewIcecastListenerMonitor() error = %v", err)
	}
	if _, err := monitor.ListenerCount(context.Background()); err == nil {
		t.Fatal("ListenerCount() error = nil, want parse error")
	}
}
