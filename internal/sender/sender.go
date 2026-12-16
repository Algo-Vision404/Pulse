package sender

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/telemetry"
)

const (
	remoteWriteVersionHeader = "0.1.0"
	maxErrorBodyBytes        = 4096
)

// ErrPermanent indicates a non-retryable Remote Write failure (e.g., invalid payload or HTTP 4xx != 429).
var ErrPermanent = errors.New("permanent remote write error")

// PermanentError captures a non-retryable HTTP or encoding failure.
type PermanentError struct {
	StatusCode int
	Body       string
	Err        error
}

func (e *PermanentError) Error() string {
	if e.StatusCode > 0 {
		if e.Body != "" {
			return fmt.Sprintf("permanent remote write error (status %d): %s", e.StatusCode, e.Body)
		}
		return fmt.Sprintf("permanent remote write error (status %d)", e.StatusCode)
	}
	if e.Err != nil {
		return fmt.Sprintf("permanent remote write error: %v", e.Err)
	}
	return ErrPermanent.Error()
}

func (e *PermanentError) Unwrap() error {
	if e.Err != nil {
		return errors.Join(ErrPermanent, e.Err)
	}
	return ErrPermanent
}

// Sender transmits metric sample batches to a remote backend.
type Sender interface {
	Send(ctx context.Context, samples []collector.Sample) error
}

// Options configures RemoteWriteSender retry and transport behavior.
type Options struct {
	Endpoint       string
	Timeout        time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	MaxAttempts    int
	HTTPClient     *http.Client
	Metrics        *telemetry.Metrics
	Logger         *slog.Logger
	SleepFn        func(ctx context.Context, d time.Duration) error
	JitterFn       func(max time.Duration) time.Duration
}

// RemoteWriteSender delivers samples via Prometheus Remote Write 1.0 over HTTP.
type RemoteWriteSender struct {
	endpoint       string
	initialBackoff time.Duration
	maxBackoff     time.Duration
	maxAttempts    int
	client         *http.Client
	metrics        *telemetry.Metrics
	logger         *slog.Logger
	sleepFn        func(ctx context.Context, d time.Duration) error
	jitterFn       func(max time.Duration) time.Duration
}

// NewRemoteWriteSender constructs a RemoteWriteSender with sane defaults for optional dependencies.
func NewRemoteWriteSender(opts Options) (*RemoteWriteSender, error) {
	if strings.TrimSpace(opts.Endpoint) == "" {
		return nil, fmt.Errorf("remote write endpoint is required")
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	initial := opts.InitialBackoff
	if initial <= 0 {
		initial = 1 * time.Second
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff < initial {
		maxBackoff = initial
	}

	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: timeout,
		}
	}
	sleepFn := opts.SleepFn
	if sleepFn == nil {
		sleepFn = sleepWithContext
	}
	jitterFn := opts.JitterFn
	if jitterFn == nil {
		jitterFn = fullJitter
	}

	return &RemoteWriteSender{
		endpoint:       opts.Endpoint,
		initialBackoff: initial,
		maxBackoff:     maxBackoff,
		maxAttempts:    opts.MaxAttempts,
		client:         client,
		metrics:        opts.Metrics,
		logger:         opts.Logger,
		sleepFn:        sleepFn,
		jitterFn:       jitterFn,
	}, nil
}

// Send encodes samples into a Snappy-compressed Prometheus WriteRequest and sends them
// with exponential backoff and randomized jitter on transient failures.
// Permanent HTTP 4xx errors (except 429) fail immediately without retrying.
func (s *RemoteWriteSender) Send(ctx context.Context, samples []collector.Sample) error {
	if len(samples) == 0 {
		return nil
	}

	reqProto, err := EncodeWriteRequest(samples)
	if err != nil {
		s.recordRejected(len(samples))
		return &PermanentError{Err: err}
	}

	payload, err := MarshalAndCompress(reqProto)
	if err != nil {
		s.recordRejected(len(samples))
		return &PermanentError{Err: err}
	}

	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		retryAfter, err := s.sendOnce(ctx, payload)
		if err == nil {
			if s.metrics != nil {
				s.metrics.SamplesSent.Add(float64(len(samples)))
			}
			return nil
		}

		if errors.Is(err, ErrPermanent) {
			s.recordRejected(len(samples))
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if s.maxAttempts > 0 && attempt >= s.maxAttempts {
			return fmt.Errorf("remote write failed after %d attempts: %w", attempt, err)
		}

		if s.metrics != nil {
			s.metrics.SendRetries.Inc()
		}

		wait := s.nextWait(attempt, retryAfter)
		if s.logger != nil {
			s.logger.Warn("remote write failed, scheduling retry",
				slog.Int("attempt", attempt),
				slog.Duration("backoff", wait),
				slog.Any("error", err),
			)
		}

		if sleepErr := s.sleepFn(ctx, wait); sleepErr != nil {
			return sleepErr
		}
	}
}

func (s *RemoteWriteSender) sendOnce(ctx context.Context, payload []byte) (time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, &PermanentError{Err: fmt.Errorf("build request: %w", err)}
	}

	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", remoteWriteVersionHeader)
	req.Header.Set("User-Agent", "pulse-agent/1.0")

	resp, err := s.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("http post %s: %w", s.endpoint, err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	_, _ = io.Copy(io.Discard, resp.Body)
	bodyText := strings.TrimSpace(string(bodyBytes))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return 0, nil
	}

	retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return retryAfter, fmt.Errorf("transient remote write error (status %d): %s", resp.StatusCode, bodyText)
	}

	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return 0, &PermanentError{
			StatusCode: resp.StatusCode,
			Body:       bodyText,
		}
	}

	return 0, fmt.Errorf("unexpected remote write status %d: %s", resp.StatusCode, bodyText)
}

func (s *RemoteWriteSender) nextWait(attempt int, retryAfter time.Duration) time.Duration {
	ceiling := s.initialBackoff
	for i := 1; i < attempt; i++ {
		if ceiling >= s.maxBackoff/2 {
			ceiling = s.maxBackoff
			break
		}
		ceiling *= 2
	}
	if ceiling > s.maxBackoff {
		ceiling = s.maxBackoff
	}

	wait := s.jitterFn(ceiling)
	if retryAfter > wait {
		if retryAfter > s.maxBackoff {
			return s.maxBackoff
		}
		return retryAfter
	}
	return wait
}

func (s *RemoteWriteSender) recordRejected(n int) {
	if s.metrics != nil && n > 0 {
		s.metrics.SamplesRejected.Add(float64(n))
	}
}

func parseRetryAfter(val string) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	secs, err := strconv.Atoi(val)
	if err != nil || secs <= 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}

func fullJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	// Full jitter spreads retries uniformly across [0, max] to avoid thundering herds.
	return time.Duration(rand.Int64N(int64(max) + 1))
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
