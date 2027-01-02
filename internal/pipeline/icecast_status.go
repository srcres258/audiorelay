package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// IcecastListenerMonitor reads the public Icecast status JSON endpoint and
// returns the listener count for one mount.
type IcecastListenerMonitor struct {
	client *http.Client
	url    string
	mount  string
}

// NewIcecastListenerMonitor constructs a monitor. An empty statusURL derives
// /status-json.xsl from the Icecast output origin.
func NewIcecastListenerMonitor(output, statusURL string) (*IcecastListenerMonitor, error) {
	outputURL, err := url.Parse(output)
	if err != nil {
		return nil, fmt.Errorf("parse Icecast output URL: %w", err)
	}
	if outputURL.Host == "" {
		return nil, fmt.Errorf("parse Icecast output URL: host is required")
	}
	mount := outputURL.Path
	if mount == "" {
		mount = "/"
	}

	if statusURL == "" {
		scheme := outputURL.Scheme
		if scheme == "icecast" {
			scheme = "http"
		} else if scheme == "icecasts" {
			scheme = "https"
		}
		statusURL = (&url.URL{Scheme: scheme, Host: outputURL.Host, Path: "/status-json.xsl"}).String()
	} else {
		parsed, err := url.Parse(statusURL)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return nil, fmt.Errorf("invalid Icecast status URL %q", statusURL)
		}
		if parsed.Scheme != "http" && parsed.Scheme != "https" {
			return nil, fmt.Errorf("Icecast status URL must use http or https")
		}
	}

	return &IcecastListenerMonitor{
		client: newIcecastClient(),
		url:    statusURL,
		mount:  mount,
	}, nil
}

// ListenerCount returns the current number of listeners on the configured
// mount. A missing mount is treated as zero; transport and parse failures are
// returned so callers can retain the active stream conservatively.
func (m *IcecastListenerMonitor) ListenerCount(ctx context.Context) (int, error) {
	count, _, err := m.MountStatus(ctx)
	return count, err
}

// MountStatus distinguishes a mount with zero listeners from a missing mount.
// Missing mounts hand 404 to clients and require a new source connection.
func (m *IcecastListenerMonitor) MountStatus(ctx context.Context) (int, bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, m.url, nil)
	if err != nil {
		return 0, false, fmt.Errorf("create Icecast status request: %w", err)
	}
	request.Header.Set("Accept", "application/json")

	response, err := m.client.Do(request)
	if err != nil {
		return 0, false, fmt.Errorf("request Icecast status: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return 0, false, fmt.Errorf("Icecast status request failed: %s", response.Status)
	}

	var envelope struct {
		IceStats struct {
			Source json.RawMessage `json:"source"`
		} `json:"icestats"`
	}
	if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		return 0, false, fmt.Errorf("decode Icecast status: %w", err)
	}
	return mountStatusForMount(envelope.IceStats.Source, m.mount)
}

type icecastSourceStatus struct {
	Mount     string `json:"mount"`
	ListenURL string `json:"listenurl"`
	Listeners int    `json:"listeners"`
}

func listenerCountForMount(raw json.RawMessage, mount string) (int, error) {
	count, _, err := mountStatusForMount(raw, mount)
	return count, err
}

func mountStatusForMount(raw json.RawMessage, mount string) (int, bool, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, false, nil
	}
	if raw[0] == '[' {
		var sources []icecastSourceStatus
		if err := json.Unmarshal(raw, &sources); err != nil {
			return 0, false, fmt.Errorf("decode Icecast sources: %w", err)
		}
		for _, source := range sources {
			if sourceMountMatches(source, mount) {
				return nonNegativeListeners(source.Listeners), true, nil
			}
		}
		return 0, false, nil
	}

	var source icecastSourceStatus
	if err := json.Unmarshal(raw, &source); err != nil {
		return 0, false, fmt.Errorf("decode Icecast source: %w", err)
	}
	if source.Mount != "" || source.ListenURL != "" {
		if sourceMountMatches(source, mount) {
			return nonNegativeListeners(source.Listeners), true, nil
		}
		return 0, false, nil
	}

	// Some Icecast versions expose one source as an object keyed by mount.
	var keyed map[string]icecastSourceStatus
	if err := json.Unmarshal(raw, &keyed); err != nil {
		return 0, false, fmt.Errorf("decode keyed Icecast sources: %w", err)
	}
	for key, item := range keyed {
		if key == mount || strings.TrimPrefix(key, "/") == strings.TrimPrefix(mount, "/") {
			return nonNegativeListeners(item.Listeners), true, nil
		}
	}
	return 0, false, nil
}

func sourceMountMatches(source icecastSourceStatus, mount string) bool {
	if source.Mount == mount {
		return true
	}
	if source.ListenURL == "" {
		return false
	}
	parsed, err := url.Parse(source.ListenURL)
	return err == nil && parsed.Path == mount
}

func nonNegativeListeners(listeners int) int {
	if listeners < 0 {
		return 0
	}
	return listeners
}
