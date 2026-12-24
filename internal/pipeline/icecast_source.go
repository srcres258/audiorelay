package pipeline

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

// IcecastSource keeps one source PUT open and allows producers to take turns
// supplying Ogg bytes. It is used by the listener-aware relay so the mount
// remains available while the real upstream is dormant.
type IcecastSource struct {
	client   *http.Client
	endpoint string
	username string
	password string
	mux      *sourceMux

	mu        sync.Mutex
	cancel    context.CancelFunc
	done      chan struct{}
	ready     chan error
	startedCh chan struct{}
	err       error
	started   bool
}

// NewIcecastSource validates output and constructs a persistent Icecast source
// session. It does not open a network connection until Start is called.
func NewIcecastSource(output string) (*IcecastSource, error) {
	parsed, err := url.Parse(output)
	if err != nil {
		return nil, fmt.Errorf("parse Icecast output URL: %w", err)
	}

	scheme := parsed.Scheme
	switch scheme {
	case "icecast":
		scheme = "http"
	case "icecasts":
		scheme = "https"
	default:
		return nil, fmt.Errorf("%w: unsupported output URL scheme %q: expected icecast or icecasts", ErrPermanent, parsed.Scheme)
	}
	if parsed.Host == "" || parsed.User == nil || parsed.User.Username() == "" {
		return nil, fmt.Errorf("%w: invalid Icecast output URL: host and source username are required", ErrPermanent)
	}
	password, passwordSet := parsed.User.Password()
	if !passwordSet || password == "" {
		return nil, fmt.Errorf("%w: invalid Icecast output URL: source password is required", ErrPermanent)
	}

	endpoint := *parsed
	endpoint.Scheme = scheme
	endpoint.User = nil
	if endpoint.Path == "" {
		endpoint.Path = "/"
	}

	return &IcecastSource{
		client:    newIcecastClient(),
		endpoint:  endpoint.String(),
		username:  parsed.User.Username(),
		password:  password,
		mux:       newSourceMux(),
		startedCh: make(chan struct{}),
	}, nil
}

// Start opens the persistent source PUT and waits for Icecast to accept it.
func (s *IcecastSource) Start(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("Icecast source start context must not be nil")
	}

	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return fmt.Errorf("Icecast source already started")
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.done = make(chan struct{})
	s.ready = make(chan error, 1)
	s.started = true
	done := s.done
	ready := s.ready
	close(s.startedCh)
	s.mu.Unlock()

	go s.run(runCtx, done, ready)
	// The request body intentionally starts empty while the relay is dormant.
	// Waiting for the response here can deadlock with servers that do not send
	// the source response until they receive the first body bytes. Errors are
	// reported through Wait and the source publisher instead.
	return nil
}

func (s *IcecastSource) run(ctx context.Context, done chan struct{}, ready chan error) {
	defer close(done)

	request, err := http.NewRequestWithContext(ctx, http.MethodPut, s.endpoint, s.mux)
	if err != nil {
		s.finish(err, ready)
		return
	}
	request.SetBasicAuth(s.username, s.password)
	request.Header.Set("Content-Type", "audio/ogg")
	request.Header.Set("User-Agent", "audiorelay")
	request.TransferEncoding = []string{"chunked"}

	response, err := s.client.Do(request)
	if err != nil {
		s.finish(fmt.Errorf("connect to Icecast: %w", err), ready)
		return
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		err := fmt.Errorf("Icecast source request failed: %s: %s", response.Status, strings.TrimSpace(string(body)))
		if isPermanentIcecastStatus(response.StatusCode) {
			err = fmt.Errorf("%w: %w", ErrPermanent, err)
		}
		s.finish(err, ready)
		return
	}

	select {
	case ready <- nil:
	default:
	}
	_, copyErr := io.Copy(io.Discard, response.Body)
	if copyErr != nil && ctx.Err() == nil {
		s.setError(fmt.Errorf("Icecast source closed: %w", copyErr))
	}
}

func (s *IcecastSource) finish(err error, ready chan error) {
	s.setError(err)
	select {
	case ready <- err:
	default:
	}
}

func (s *IcecastSource) setError(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

// Publish attaches one producer to the persistent source until the producer
// ends, the caller cancels it, or the Icecast source connection fails.
func (s *IcecastSource) Publish(ctx context.Context, stream io.ReadCloser, producerDone <-chan struct{}) error {
	if ctx == nil {
		return fmt.Errorf("Icecast publish context must not be nil")
	}
	if stream == nil {
		return fmt.Errorf("Icecast publish stream must not be nil")
	}

	generation, drained := s.mux.attach(ctx, stream)
	defer s.mux.detach(generation)

	s.mu.Lock()
	done := s.done
	startedCh := s.startedCh
	s.mu.Unlock()
	if done == nil {
		select {
		case <-startedCh:
			s.mu.Lock()
			done = s.done
			s.mu.Unlock()
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	select {
	case <-producerDone:
		select {
		case <-drained:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			s.mu.Lock()
			err := s.err
			s.mu.Unlock()
			if err == nil {
				return io.EOF
			}
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		s.mu.Lock()
		err := s.err
		s.mu.Unlock()
		if err == nil {
			return io.EOF
		}
		return err
	}
}

// Wait reports the source session result after it ends.
func (s *IcecastSource) Wait() error {
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done == nil {
		return fmt.Errorf("Icecast source is not started")
	}
	<-done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Stop closes the source connection and waits for its request goroutine.
func (s *IcecastSource) Stop(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("Icecast source stop context must not be nil")
	}
	s.mu.Lock()
	cancel := s.cancel
	done := s.done
	s.mu.Unlock()
	if done == nil {
		return nil
	}
	if cancel != nil {
		cancel()
	}
	s.mux.close()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type sourceChunk struct {
	generation uint64
	body       []byte
}

type sourceMux struct {
	chunks chan sourceChunk
	closed chan struct{}

	mu         sync.Mutex
	generation uint64
	cancel     context.CancelFunc
	pending    []byte
	bridge     *oggBridge
	closedOnce sync.Once
}

func newSourceMux() *sourceMux {
	return &sourceMux{
		chunks: make(chan sourceChunk),
		closed: make(chan struct{}),
		bridge: newOggBridge(),
	}
}

func (m *sourceMux) attach(ctx context.Context, stream io.ReadCloser) (uint64, <-chan struct{}) {
	m.mu.Lock()
	if m.cancel != nil {
		m.cancel()
	}
	producerCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.generation++
	generation := m.generation
	producerID := m.bridge.beginProducer()
	drained := make(chan struct{})
	m.mu.Unlock()

	go func() {
		defer close(drained)
		defer stream.Close()
		buffer := make([]byte, 32*1024)
		for {
			n, err := stream.Read(buffer)
			if n > 0 {
				body := m.bridge.process(producerID, buffer[:n])
				if len(body) == 0 {
					if err != nil {
						return
					}
					continue
				}
				select {
				case m.chunks <- sourceChunk{generation: generation, body: body}:
				case <-producerCtx.Done():
					return
				case <-m.closed:
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	return generation, drained
}

func (m *sourceMux) detach(generation uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if generation != m.generation {
		return
	}
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}
	m.generation++
}

func (m *sourceMux) Read(p []byte) (int, error) {
	for {
		m.mu.Lock()
		if len(m.pending) > 0 {
			n := copy(p, m.pending)
			m.pending = m.pending[n:]
			m.mu.Unlock()
			return n, nil
		}
		generation := m.generation
		m.mu.Unlock()

		select {
		case chunk := <-m.chunks:
			if chunk.generation != generation {
				continue
			}
			m.mu.Lock()
			if chunk.generation == m.generation {
				m.pending = chunk.body
			}
			m.mu.Unlock()
		case <-m.closed:
			return 0, io.EOF
		}
	}
}

func (m *sourceMux) Close() error {
	m.close()
	return nil
}

func (m *sourceMux) close() {
	m.closedOnce.Do(func() {
		close(m.closed)
		m.mu.Lock()
		if m.cancel != nil {
			m.cancel()
		}
		m.mu.Unlock()
	})
}

var _ io.ReadCloser = (*sourceMux)(nil)
