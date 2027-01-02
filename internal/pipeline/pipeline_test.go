package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestBuildFFmpegArgs(t *testing.T) {
	t.Parallel()

	spec := testSpec()
	got := buildFFmpegArgs(spec)
	want := []string{
		"-hide_banner",
		"-nostdin",
		"-loglevel", "warning",
		"-rw_timeout", "10000000",
		"-reconnect", "1",
		"-reconnect_streamed", "1",
		"-reconnect_delay_max", "4",
		"-seg_max_retry", "3",
		"-i", spec.Input,
		"-map", "0:a:0",
		"-vn",
		"-c:a", "libopus",
		"-application", "audio",
		"-b:a", "32k",
		"-vbr", "on",
		"-ac", "2",
		"-ar", "48000",
		"-f", "ogg",
		"pipe:1",
	}

	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("buildFFmpegArgs() = %#v, want %#v", got, want)
	}
}

func TestSilenceIsPacedAtRealTime(t *testing.T) {
	args := buildSilenceArgs(testSpec())
	input := slices.Index(args, "-i")
	pace := slices.Index(args, "-re")
	if pace < 0 || input < 0 || pace >= input {
		t.Errorf("silence input must be paced before -i: %v", args)
	}
}

func TestBuildFFmpegArgsPutsNetworkOptionsBeforeInput(t *testing.T) {
	t.Parallel()

	args := buildFFmpegArgs(testSpec())
	inputIndex := -1
	for i, arg := range args {
		if arg == "-i" {
			inputIndex = i
			break
		}
	}
	if inputIndex < 0 {
		t.Fatalf("buildFFmpegArgs() = %#v, want an -i option", args)
	}

	// ffmpeg only applies protocol and demuxer options to the input that
	// follows them on the command line.
	for _, option := range []string{"-rw_timeout", "-reconnect", "-seg_max_retry"} {
		index := slices.Index(args, option)
		if index < 0 {
			t.Errorf("buildFFmpegArgs() = %#v, want option %q", args, option)
			continue
		}
		if index > inputIndex {
			t.Errorf("option %q at %d comes after -i at %d", option, index, inputIndex)
		}
	}
}

func TestNewFFmpegValidatesSpec(t *testing.T) {
	t.Parallel()

	if _, err := NewFFmpeg(testSpec()); err != nil {
		t.Fatalf("NewFFmpeg(valid spec) error = %v", err)
	}
	if _, err := NewFFmpeg(Spec{}); err == nil {
		t.Fatal("NewFFmpeg(empty spec) error = nil, want error")
	} else if !errors.Is(err, ErrPermanent) {
		t.Errorf("NewFFmpeg(empty spec) error = %v, want error wrapping %v", err, ErrPermanent)
	}
}

func TestFFmpegPipelineLifecycle(t *testing.T) {
	script := writeExecutable(t, `#!/bin/sh
exit 0
`)

	p := newTestPipeline(script)
	if err := p.Wait(); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Wait() before Start error = %v, want %v", err, ErrNotStarted)
	}

	ctx := context.Background()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := p.Start(ctx); !errors.Is(err, ErrAlreadyStarted) {
		t.Errorf("second Start() error = %v, want %v", err, ErrAlreadyStarted)
	}
	if err := p.Wait(); err != nil {
		t.Fatalf("Wait() error = %v, want nil", err)
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Errorf("Stop() after exit error = %v, want nil", err)
	}
}

func TestFormatProcessErrorClassifiesUpstreamHTTPFailures(t *testing.T) {
	t.Parallel()

	processErr := errors.New("exit status 1")
	tests := []struct {
		name      string
		stderr    string
		permanent bool
	}{
		{name: "not found", stderr: "[http @ 0x1] HTTP error 404 Not Found\nError opening input: Server returned 404 Not Found", permanent: true},
		{name: "unauthorized", stderr: "[http @ 0x1] HTTP error 401 Unauthorized\nError opening input files: Server returned 401 Unauthorized", permanent: true},
		{name: "forbidden", stderr: "Error opening input: Server returned 403 Forbidden", permanent: true},
		{name: "segment not found", stderr: "[http @ 0x1] HTTP error 404 Not Found\n[hls @ 0x1] Failed to open segment", permanent: false},
		{name: "request timeout", stderr: "Error opening input: HTTP error 408 Request Timeout", permanent: false},
		{name: "rate limited", stderr: "Error opening input: HTTP error 429 Too Many Requests", permanent: false},
		{name: "server error", stderr: "Error opening input: HTTP error 503 Service Unavailable", permanent: false},
		{name: "network failure", stderr: "Connection timed out", permanent: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := formatProcessError(processErr, tt.stderr)
			if got := errors.Is(err, ErrPermanent); got != tt.permanent {
				t.Errorf("errors.Is(ErrPermanent) = %t, want %t: %v", got, tt.permanent, err)
			}
			if !errors.Is(err, processErr) {
				t.Errorf("error = %v, want process error %v", err, processErr)
			}
		})
	}
}

func TestFFmpegPipelineClassifiesUpstreamHTTPFailure(t *testing.T) {
	script := writeExecutable(t, `#!/bin/sh
printf '[http @ 0x1] HTTP error 404 Not Found\nError opening input: Server returned 404 Not Found\n' >&2
exit 1
`)

	p := newTestPipeline(script)
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	err := p.Wait()
	if !errors.Is(err, ErrPermanent) {
		t.Errorf("Wait() error = %v, want error wrapping %v", err, ErrPermanent)
	}
	if !strings.Contains(err.Error(), "HTTP error 404") {
		t.Errorf("Wait() error = %v, want HTTP status context", err)
	}
}

func TestFFmpegPipelineReportsProcessError(t *testing.T) {
	script := writeExecutable(t, `#!/bin/sh
printf 'synthetic ffmpeg failure\n' >&2
exit 7
`)

	p := newTestPipeline(script)
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	err := p.Wait()
	if err == nil {
		t.Fatal("Wait() error = nil, want process error")
	}
	if !strings.Contains(err.Error(), "synthetic ffmpeg failure") {
		t.Errorf("Wait() error = %v, want stderr context", err)
	}
}

func TestFFmpegPipelinePreservesProcessAndPublisherErrors(t *testing.T) {
	script := writeExecutable(t, `#!/bin/sh
printf 'synthetic ffmpeg failure\n' >&2
exit 7
`)
	publisherErr := errors.New("synthetic Icecast failure")
	p := newFFmpegWithPublisher(
		script,
		buildFFmpegArgs(testSpec()),
		slog.Default(),
		func(context.Context, io.ReadCloser, <-chan struct{}) error {
			return publisherErr
		},
	)
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	err := p.Wait()
	if !errors.Is(err, publisherErr) {
		t.Errorf("Wait() error = %v, want error wrapping %v", err, publisherErr)
	}
	if !strings.Contains(err.Error(), "synthetic ffmpeg failure") {
		t.Errorf("Wait() error = %v, want ffmpeg stderr context", err)
	}
}

func TestFFmpegPipelineStopsWhenSinkStalls(t *testing.T) {
	// A decoder that keeps producing bytes is stalled only if the sink stops
	// consuming them; cat dies of SIGPIPE once the pipe reader is closed.
	script := writeExecutable(t, `#!/bin/sh
exec cat /dev/zero
`)

	stalled := make(chan struct{})
	p := newFFmpegWithPublisher(
		script,
		buildFFmpegArgs(testSpec()),
		slog.Default(),
		func(ctx context.Context, stream io.ReadCloser, _ <-chan struct{}) error {
			defer stream.Close()
			<-stalled
			<-ctx.Done()
			return ctx.Err()
		},
	)
	p.publishStallTimeout = 50 * time.Millisecond

	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	// No reader: the publisher blocks until the watchdog cancels it.
	close(stalled)

	err := p.Wait()
	if err == nil {
		t.Fatal("Wait() error = nil, want sink stall error")
	}
	if !strings.Contains(err.Error(), "sink stalled") {
		t.Errorf("Wait() error = %v, want sink stall context", err)
	}
}

func TestFFmpegPipelineStopTerminatesProcess(t *testing.T) {
	script := writeExecutable(t, `#!/bin/sh
trap '' INT TERM
while :; do :; done
`)

	p := newTestPipeline(script)
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() error = %v, want nil", err)
	}

	if err := p.Wait(); err == nil {
		t.Fatal("Wait() after Stop() error = nil, want process termination error")
	}
}

func newTestPipeline(executable string) Pipeline {
	return newFFmpegWithPublisher(
		executable,
		buildFFmpegArgs(testSpec()),
		slog.Default(),
		func(_ context.Context, stream io.ReadCloser, producerDone <-chan struct{}) error {
			defer stream.Close()
			if _, err := io.Copy(io.Discard, stream); err != nil {
				return err
			}
			<-producerDone
			return nil
		},
	)
}

func testSpec() Spec {
	return Spec{
		Input:      "https://upstream.example/live.m3u8",
		Output:     "icecast://source:password@localhost:8000/tv.opus",
		Bitrate:    "32k",
		Channels:   2,
		SampleRate: 48000,
	}
}

func writeExecutable(t *testing.T, contents string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "fake-ffmpeg")
	if err := os.WriteFile(path, []byte(contents), 0o700); err != nil {
		t.Fatalf("write fake ffmpeg: %v", err)
	}
	return path
}
