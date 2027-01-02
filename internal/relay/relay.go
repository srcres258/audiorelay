// Package relay is the control plane of audiorelay.
//
// It owns the lifecycle of a media pipeline: it validates configuration,
// builds a pipeline through a Backend, keeps it running across upstream
// failures, and shuts it down when the process context is cancelled.
// It deliberately knows nothing about HLS, Opus or Icecast internals.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"reflect"
	"strings"
	"time"

	"github.com/srcres258/audiorelay/internal/config"
	"github.com/srcres258/audiorelay/internal/hlsfetch"
	"github.com/srcres258/audiorelay/internal/pipeline"
)

const (
	// defaultRestartBackoff is deliberately short: every pipeline restart
	// tears down the Icecast source connection, which makes the mount vanish
	// for the duration of the outage and hands 404 to new listeners.
	defaultRestartBackoff = time.Second
	// defaultMaxRestartBackoff keeps the outage gap small. Measured against
	// a local origin, an 8 s upstream outage left the Icecast mount absent
	// for 8 s plus this cap, so the cap is what determines how quickly
	// listeners stop seeing 404 after the upstream recovers. Retrying a dead
	// origin every couple of seconds costs one playlist request per attempt,
	// which is far cheaper than a mount that stays absent.
	defaultMaxRestartBackoff = 2 * time.Second
	// defaultBackoffResetAfter shortens the window in which repeated short
	// failures keep escalating the delay: a pipeline that survived this long
	// is treated as healthy again.
	defaultBackoffResetAfter = 10 * time.Second
	defaultStopTimeout       = 5 * time.Second
)

// restartPolicy controls the behaviour of the supervisor after a pipeline
// stops unexpectedly. It is kept private so the public API remains small;
// tests use newWithPolicy to avoid waiting for production backoff durations.
type restartPolicy struct {
	initialBackoff    time.Duration
	maxBackoff        time.Duration
	backoffResetAfter time.Duration
	stopTimeout       time.Duration
}

func defaultRestartPolicy() restartPolicy {
	return restartPolicy{
		initialBackoff:    defaultRestartBackoff,
		maxBackoff:        defaultMaxRestartBackoff,
		backoffResetAfter: defaultBackoffResetAfter,
		stopTimeout:       defaultStopTimeout,
	}
}

// inputFeed is the narrow lifecycle owned by the relay. Its local URL stays
// stable while the relay restarts ffmpeg pipelines.
type inputFeed interface {
	Start(context.Context) (string, error)
	Stop(context.Context) error
}

type inputFeedFactory func(input string, logger *slog.Logger) (inputFeed, error)

// Relay supervises one pipeline for one configured source/sink pair.
type Relay struct {
	cfg         config.Config
	backend     pipeline.Backend
	feedFactory inputFeedFactory
	policy      restartPolicy
	logger      *slog.Logger
}

// New validates cfg and returns a Relay that will build its pipeline from
// backend when Run is called.
func New(cfg config.Config, backend pipeline.Backend) (*Relay, error) {
	return NewWithLogger(cfg, backend, slog.Default())
}

// NewWithLogger constructs a Relay using logger for lifecycle and retry
// messages. A nil logger uses slog.Default().
func NewWithLogger(cfg config.Config, backend pipeline.Backend, logger *slog.Logger) (*Relay, error) {
	return newWithPolicyAndLoggerAndFeedFactory(cfg, backend, defaultRestartPolicy(), logger, newHLSFeed)
}

// newWithPolicy is the test constructor. It deliberately leaves HLS fetching
// disabled so supervisor tests remain independent of a real HTTP origin.
func newWithPolicy(cfg config.Config, backend pipeline.Backend, policy restartPolicy) (*Relay, error) {
	return newWithPolicyAndLoggerAndFeedFactory(cfg, backend, policy, slog.Default(), nil)
}

func newWithPolicyAndLogger(cfg config.Config, backend pipeline.Backend, policy restartPolicy, logger *slog.Logger) (*Relay, error) {
	return newWithPolicyAndLoggerAndFeedFactory(cfg, backend, policy, logger, nil)
}

func newWithPolicyAndLoggerAndFeedFactory(cfg config.Config, backend pipeline.Backend, policy restartPolicy, logger *slog.Logger, feedFactory inputFeedFactory) (*Relay, error) {
	if err := config.Validate(cfg); err != nil {
		return nil, fmt.Errorf("validate relay configuration: %w", err)
	}
	if isNilBackend(backend) {
		return nil, ErrNilBackend
	}
	if policy.initialBackoff <= 0 {
		return nil, fmt.Errorf("initial restart backoff must be positive")
	}
	if policy.maxBackoff < policy.initialBackoff {
		return nil, fmt.Errorf("maximum restart backoff must not be less than initial backoff")
	}
	if policy.backoffResetAfter <= 0 {
		return nil, fmt.Errorf("restart backoff reset period must be positive")
	}
	if policy.stopTimeout <= 0 {
		return nil, fmt.Errorf("stop timeout must be positive")
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Relay{
		cfg:         cfg,
		backend:     backend,
		feedFactory: feedFactory,
		policy:      policy,
		logger:      logger,
	}, nil
}

// Run starts the relay and keeps it alive until ctx is cancelled. Production
// ffmpeg backends use the listener-aware persistent-mount mode; test or custom
// backends that do not provide that extension retain the original always-on
// supervisor.
func (r *Relay) Run(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("relay context must not be nil")
	}
	if backend, ok := r.backend.(onDemandBackend); ok {
		return r.runOnDemand(ctx, backend)
	}
	return r.runAlwaysOn(ctx)
}

// runAlwaysOn starts the pipeline and keeps it alive until ctx is cancelled.
//
// A backend construction, start, or wait failure is treated as transient unless
// it wraps pipeline.ErrPermanent. Transient failures retry with capped
// exponential backoff. A pipeline that ran long enough resets that backoff so
// an isolated later failure recovers promptly. Cancelling ctx stops the current
// pipeline and returns nil.
func (r *Relay) runAlwaysOn(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("relay context must not be nil")
	}

	spec := pipeline.Spec{
		Output:     r.cfg.Output,
		Bitrate:    r.cfg.Bitrate,
		Channels:   r.cfg.Channels,
		SampleRate: r.cfg.SampleRate,
	}
	input := r.cfg.Input
	var feed inputFeed
	feedDisabled := r.feedFactory == nil
	defer func() {
		if feed != nil {
			if err := stopPipelineFeed(feed, r.policy.stopTimeout); err != nil {
				r.logger.Error("upstream HLS feed stop failed", "error", err)
			}
		}
	}()

	backoff := r.policy.initialBackoff
	r.logger.Info("relay started")
	for {
		if err := ctx.Err(); err != nil {
			r.logger.Info("relay stopped", "reason", "context cancelled")
			return nil
		}

		var err error
		if feed == nil && !feedDisabled {
			feed, input, err = r.startFeed(ctx)
			if errors.Is(err, hlsfetch.ErrNotHLS) {
				feed = nil
				if isHTTPInput(r.cfg.Input) {
					err = permanentNonHLSHTTPError(err)
				} else {
					input = r.cfg.Input
					feedDisabled = true
					err = nil
				}
			}
			if err != nil {
				r.logger.Error("upstream HLS feed start failed", "error", err)
			}
		}
		spec.Input = input

		var current pipeline.Pipeline
		if err == nil {
			current, err = r.backend.New(spec)
		}
		if err == nil && isNilPipeline(current) {
			current = nil
			err = fmt.Errorf("backend returned a nil pipeline")
		}
		if err != nil {
			r.logger.Error("pipeline creation failed", "error", err)
		}
		var startedAt time.Time
		if err == nil {
			r.logger.Info("starting pipeline")
			err = current.Start(ctx)
			if err != nil {
				r.logger.Error("pipeline start failed", "error", err)
			} else {
				startedAt = time.Now()
			}
		}
		if err == nil {
			err = waitForPipeline(ctx, current)
			if err != nil {
				r.logger.Error("pipeline exited", "error", err)
			} else {
				r.logger.Warn("pipeline exited unexpectedly")
			}
		}

		if ctx.Err() != nil {
			if current != nil {
				if stopErr := stopPipeline(current, r.policy.stopTimeout); stopErr != nil {
					r.logger.Error("pipeline stop failed", "error", stopErr)
				}
			}
			r.logger.Info("relay stopped", "reason", "context cancelled")
			return nil
		}

		if err == nil {
			err = fmt.Errorf("pipeline exited unexpectedly")
		}
		if errors.Is(err, pipeline.ErrPermanent) {
			r.logger.Error("pipeline cannot be restarted", "error", err)
			return err
		}
		if !startedAt.IsZero() && time.Since(startedAt) >= r.policy.backoffResetAfter {
			if backoff != r.policy.initialBackoff {
				r.logger.Info("resetting restart backoff", "previous_backoff", backoff)
			}
			backoff = r.policy.initialBackoff
		}
		r.logger.Warn("retrying pipeline", "backoff", backoff, "error", err)
		if err := waitForRestart(ctx, backoff); err != nil {
			r.logger.Info("relay stopped", "reason", "context cancelled")
			return nil
		}
		backoff = nextBackoff(backoff, r.policy.maxBackoff)
	}
}

func newHLSFeed(input string, logger *slog.Logger) (inputFeed, error) {
	return hlsfetch.New(input, hlsfetch.Options{Logger: logger})
}

func isHTTPInput(input string) bool {
	parsed, err := url.Parse(input)
	if err != nil {
		return false
	}
	return strings.EqualFold(parsed.Scheme, "http") || strings.EqualFold(parsed.Scheme, "https")
}

func permanentNonHLSHTTPError(err error) error {
	return fmt.Errorf("%w: HTTP(S) input is not an HLS playlist; direct ffmpeg HTTP requests are disabled: %w", pipeline.ErrPermanent, err)
}

func (r *Relay) startFeed(ctx context.Context) (inputFeed, string, error) {
	feed, err := r.feedFactory(r.cfg.Input, r.logger)
	if err != nil {
		return nil, "", fmt.Errorf("create upstream HLS feed: %w", err)
	}
	input, err := feed.Start(ctx)
	if err != nil {
		stopCtx, cancel := context.WithTimeout(context.Background(), r.policy.stopTimeout)
		defer cancel()
		if stopErr := feed.Stop(stopCtx); stopErr != nil {
			err = errors.Join(err, fmt.Errorf("stop failed feed: %w", stopErr))
		}
		if errors.Is(err, hlsfetch.ErrPermanent) {
			return nil, "", fmt.Errorf("%w: start upstream HLS feed: %w", pipeline.ErrPermanent, err)
		}
		return nil, "", fmt.Errorf("start upstream HLS feed: %w", err)
	}
	r.logger.Info("upstream HLS fetch started", "local_input", input, "cached_segments", feedStats(feed).CachedSegments)
	return feed, input, nil
}

// feedStats avoids making observability a requirement of the tiny lifecycle
// interface used by tests. The production hlsfetch.Feed exposes it.
func feedStats(feed inputFeed) hlsfetch.Stats {
	if concrete, ok := feed.(interface{ Stats() hlsfetch.Stats }); ok {
		return concrete.Stats()
	}
	return hlsfetch.Stats{}
}

func stopPipelineFeed(feed inputFeed, timeout time.Duration) error {
	stopCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return feed.Stop(stopCtx)
}

func waitForPipeline(ctx context.Context, current pipeline.Pipeline) error {
	result := make(chan error, 1)
	go func() {
		result <- current.Wait()
	}()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func stopPipeline(current pipeline.Pipeline, timeout time.Duration) error {
	stopCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return current.Stop(stopCtx)
}

func waitForRestart(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func nextBackoff(current, maximum time.Duration) time.Duration {
	if current >= maximum/2 {
		return maximum
	}
	return current * 2
}

func isNilBackend(backend pipeline.Backend) bool {
	return isNilInterface(backend)
}

func isNilPipeline(current pipeline.Pipeline) bool {
	return isNilInterface(current)
}

func isNilInterface(value any) bool {
	if value == nil {
		return true
	}

	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
