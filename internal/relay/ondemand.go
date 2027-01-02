package relay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/srcres258/audiorelay/internal/config"
	"github.com/srcres258/audiorelay/internal/hlsfetch"
	"github.com/srcres258/audiorelay/internal/pipeline"
)

// onDemandBackend is implemented by the production ffmpeg backend. Keeping it
// optional preserves the small fake Backend contract used by supervisor tests.
type onDemandBackend interface {
	NewWithPublisher(pipeline.Spec, pipeline.Publisher) (pipeline.Pipeline, error)
	NewSilenceWithPublisher(pipeline.Spec, pipeline.Publisher) (pipeline.Pipeline, error)
}

// runOnDemand retries lost Icecast source sessions, including a missing mount
// that would otherwise leave new clients receiving 404 indefinitely.
func (r *Relay) runOnDemand(ctx context.Context, backend onDemandBackend) error {
	backoff := r.policy.initialBackoff
	for ctx.Err() == nil {
		err := r.runOnDemandSession(ctx, backend)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, pipeline.ErrPermanent) {
			return err
		}
		r.logger.Warn("reconnecting Icecast source", "error", err, "backoff", backoff)
		if waitForRestart(ctx, backoff) != nil {
			return nil
		}
		backoff = nextBackoff(backoff, r.policy.maxBackoff)
	}
	return nil
}

func (r *Relay) runOnDemandSession(ctx context.Context, backend onDemandBackend) error {
	status, err := pipeline.NewIcecastListenerMonitor(r.cfg.Output, r.cfg.IcecastStatusURL)
	if err != nil {
		return fmt.Errorf("create Icecast listener monitor: %w", err)
	}
	source, err := pipeline.NewIcecastSource(r.cfg.Output)
	if err != nil {
		return fmt.Errorf("create persistent Icecast source: %w", err)
	}
	spec := pipeline.Spec{
		Output:     r.cfg.Output,
		Bitrate:    r.cfg.Bitrate,
		Channels:   r.cfg.Channels,
		SampleRate: r.cfg.SampleRate,
	}
	silence, err := startSilence(ctx, backend, spec, source)
	if err != nil {
		return err
	}
	if err := source.Start(ctx); err != nil {
		_ = silence.Stop(context.Background())
		return err
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), r.policy.stopTimeout)
		defer cancel()
		if err := source.Stop(stopCtx); err != nil {
			r.logger.Error("persistent Icecast source stop failed", "error", err)
		}
	}()

	pollInterval := r.cfg.ListenerPollInterval
	if pollInterval <= 0 {
		pollInterval = config.DefaultListenerPollInterval
	}
	idleDelay := r.cfg.IdleStopDelay
	if idleDelay <= 0 {
		idleDelay = config.DefaultIdleStopDelay
	}

	silenceDone := waitPipeline(silence)
	sourceDone := waitSource(source)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	var (
		active       pipeline.Pipeline
		activeDone   <-chan error
		feed         inputFeed
		zeroSince    time.Time
		retryAfter   time.Time
		backoff      = r.policy.initialBackoff
		missing      int
		seenMount    bool
		mountWasGone bool
		startedAt    = time.Now()
	)

	r.logger.Info("listener-aware relay started", "idle_stop_delay", idleDelay, "listener_poll_interval", pollInterval)

	// shutdown releases the active pipeline and dormant producer before the
	// deferred source stop closes the persistent mount.
	shutdown := func() {
		if active != nil {
			if err := r.stopOnDemandActive(active, feed); err != nil {
				r.logger.Error("active pipeline cleanup failed", "error", err)
			}
			active = nil
			activeDone = nil
			feed = nil
		}
		if silence != nil {
			if err := silence.Stop(context.Background()); err != nil {
				r.logger.Error("dormant silence producer stop failed", "error", err)
			}
			silence = nil
			silenceDone = nil
		}
	}
	defer shutdown()

	poll := func() error {
		count, present, pollErr := status.MountStatus(ctx)
		if pollErr != nil {
			r.logger.Warn("Icecast listener status unavailable; retaining current state", "error", pollErr)
			return nil
		}
		if !present {
			missing++
			if missing == 1 {
				mountWasGone = true
				r.logger.Warn("Icecast mount absent from status; confirming before reconnect", "seen_before", seenMount)
			}
			// Allow the source PUT to register before declaring the mount lost.
			if missing >= 2 && (seenMount || time.Since(startedAt) >= 3*time.Second) {
				return fmt.Errorf("Icecast mount missing from status for %d polls; reconnect source", missing)
			}
			return nil
		}
		missing = 0
		seenMount = true
		if mountWasGone {
			r.logger.Info("Icecast mount is visible in status again")
		}
		mountWasGone = false
		r.logger.Debug("Icecast listener count", "listeners", count)
		if active != nil && feed != nil && count > 0 {
			stats := feedStats(feed)
			if stale, age, limit := staleFeed(stats, time.Now()); stale {
				r.logger.Warn("upstream HLS media stalled; reconnecting feed and pipeline", "last_segment_age", age, "threshold", limit, "cached_segments", stats.CachedSegments, "last_fetch_delay", stats.LastFetchDelay, "reloads", stats.Reloads, "retries", stats.Retries)
				if err := r.stopOnDemandActive(active, feed); err != nil {
					r.logger.Error("stalled upstream cleanup failed", "error", err)
				}
				active, activeDone, feed = nil, nil, nil
				silence, err = startSilence(ctx, backend, spec, source)
				if err != nil {
					return fmt.Errorf("start silence after upstream stall: %w", err)
				}
				silenceDone = waitPipeline(silence)
				retryAfter = time.Now().Add(backoff)
				backoff = nextBackoff(backoff, r.policy.maxBackoff)
				return nil
			}
		}
		if count > 0 {
			zeroSince = time.Time{}
			if active == nil && time.Now().Before(retryAfter) {
				return nil
			}
			if active == nil {
				if silence != nil {
					if err := silence.Stop(context.Background()); err != nil {
						r.logger.Warn("stop dormant silence producer failed", "error", err)
						return nil
					}
					silence = nil
					silenceDone = nil
				}
				if err := r.startOnDemandActive(ctx, backend, source, &spec, &feed, &active); err != nil {
					if errors.Is(err, pipeline.ErrPermanent) {
						return fmt.Errorf("start active upstream: %w", err)
					}
					r.logger.Warn("active upstream start failed; retaining silent mount", "error", err)
					var restartErr error
					silence, restartErr = startSilence(ctx, backend, spec, source)
					if restartErr != nil {
						return fmt.Errorf("restart dormant silence producer: %w", restartErr)
					}
					silenceDone = waitPipeline(silence)
					retryAfter = time.Now().Add(backoff)
					backoff = nextBackoff(backoff, r.policy.maxBackoff)
					return nil
				}
				activeDone = waitPipeline(active)
				backoff = r.policy.initialBackoff
				r.logger.Info("active upstream started")
			}
			return nil
		}

		if active == nil {
			return nil
		}
		if zeroSince.IsZero() {
			zeroSince = time.Now()
			r.logger.Info("no Icecast listeners; starting idle grace timer", "delay", idleDelay)
			return nil
		}
		if time.Since(zeroSince) < idleDelay {
			return nil
		}
		if err := r.stopOnDemandActive(active, feed); err != nil {
			r.logger.Error("stop active upstream failed", "error", err)
			return nil
		}
		active = nil
		activeDone = nil
		feed = nil
		silence, err = startSilence(ctx, backend, spec, source)
		if err != nil {
			return fmt.Errorf("restart dormant silence producer: %w", err)
		}
		silenceDone = waitPipeline(silence)
		zeroSince = time.Time{}
		backoff = r.policy.initialBackoff
		r.logger.Info("upstream stopped after idle grace; silent mount retained")
		return nil
	}

	// Poll immediately so the first listener does not wait for a full interval.
	if err := poll(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-sourceDone:
			if ctx.Err() != nil {
				return nil
			}
			if err == nil {
				err = fmt.Errorf("persistent Icecast source closed unexpectedly")
			}
			return err
		case err := <-silenceDone:
			if ctx.Err() != nil {
				return nil
			}
			if err == nil {
				err = fmt.Errorf("dormant silence producer exited unexpectedly")
			}
			return err
		case err := <-activeDone:
			if active == nil {
				continue
			}
			if errors.Is(err, pipeline.ErrPermanent) {
				return fmt.Errorf("active pipeline failed: %w", err)
			}
			if err != nil && !errors.Is(err, context.Canceled) {
				r.logger.Warn("active pipeline exited; returning to silent mount", "error", err)
			}
			if stopErr := r.stopOnDemandActive(active, feed); stopErr != nil {
				r.logger.Error("active pipeline cleanup failed", "error", stopErr)
			}
			active = nil
			activeDone = nil
			feed = nil
			silence, err = startSilence(ctx, backend, spec, source)
			if err != nil {
				return err
			}
			silenceDone = waitPipeline(silence)
			zeroSince = time.Time{}
			retryAfter = time.Now().Add(backoff)
			backoff = nextBackoff(backoff, r.policy.maxBackoff)
		case <-ticker.C:
			if err := poll(); err != nil {
				return err
			}
		}
	}
}

// A live playlist should yield another segment within three target durations.
// The 15-second floor tolerates ordinary reload jitter and short CDN outages.
func staleFeed(stats hlsfetch.Stats, now time.Time) (bool, time.Duration, time.Duration) {
	limit := 15 * time.Second
	if stats.TargetDuration > 0 && stats.TargetDuration*3 > limit {
		limit = stats.TargetDuration * 3
	}
	if stats.LastSegmentAt.IsZero() {
		return false, 0, limit // non-HLS inputs and feeds without health stats
	}
	age := now.Sub(stats.LastSegmentAt)
	return age > limit, age, limit
}

func startSilence(ctx context.Context, backend onDemandBackend, spec pipeline.Spec, source *pipeline.IcecastSource) (pipeline.Pipeline, error) {
	silence, err := backend.NewSilenceWithPublisher(spec, source.Publish)
	if err != nil {
		return nil, fmt.Errorf("create dormant silence producer: %w", err)
	}
	if err := silence.Start(ctx); err != nil {
		return nil, fmt.Errorf("start dormant silence producer: %w", err)
	}
	return silence, nil
}

func (r *Relay) startOnDemandActive(ctx context.Context, backend onDemandBackend, source *pipeline.IcecastSource, spec *pipeline.Spec, feed *inputFeed, active *pipeline.Pipeline) error {
	var err error
	var input string
	if r.feedFactory != nil {
		*feed, input, err = r.startFeed(ctx)
		if errors.Is(err, hlsfetch.ErrNotHLS) {
			if isHTTPInput(r.cfg.Input) {
				return permanentNonHLSHTTPError(err)
			}
			*feed = nil
			input = r.cfg.Input
			err = nil
		}
		if err != nil {
			return err
		}
	} else {
		input = r.cfg.Input
	}
	spec.Input = input
	current, err := backend.NewWithPublisher(*spec, source.Publish)
	if err != nil {
		if *feed != nil {
			_ = stopPipelineFeed(*feed, r.policy.stopTimeout)
			*feed = nil
		}
		return err
	}
	if err := current.Start(ctx); err != nil {
		if *feed != nil {
			_ = stopPipelineFeed(*feed, r.policy.stopTimeout)
			*feed = nil
		}
		return err
	}
	*active = current
	return nil
}

func (r *Relay) stopOnDemandActive(active pipeline.Pipeline, feed inputFeed) error {
	var joined error
	if active != nil {
		if err := stopPipeline(active, r.policy.stopTimeout); err != nil && !errors.Is(err, pipeline.ErrNotStarted) {
			joined = errors.Join(joined, err)
		}
	}
	if feed != nil {
		if err := stopPipelineFeed(feed, r.policy.stopTimeout); err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

func waitPipeline(current pipeline.Pipeline) <-chan error {
	result := make(chan error, 1)
	go func() { result <- current.Wait() }()
	return result
}

func waitSource(source *pipeline.IcecastSource) <-chan error {
	result := make(chan error, 1)
	go func() { result <- source.Wait() }()
	return result
}
