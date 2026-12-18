package sender

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/telemetry"
)

func sampleBatch() []collector.Sample {
	now := time.Unix(1700000000, 0).UTC()
	return []collector.Sample{
		collector.NewSample(collector.MetricCPUUtilizationPercent, collector.MetricGauge, 55.2, now, "host-1", nil),
		collector.NewSample(collector.MetricMemoryUsedBytes, collector.MetricGauge, 1024, now, "host-1", nil),
	}
}

func TestRemoteWriteSenderSuccessHeadersAndPayload(t *testing.T) {
	var gotContentType, gotEncoding, gotVersion string
	var decoded prompb.WriteRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotContentType = r.Header.Get("Content-Type")
		gotEncoding = r.Header.Get("Content-Encoding")
		gotVersion = r.Header.Get("X-Prometheus-Remote-Write-Version")

		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		raw, err := snappy.Decode(nil, body)
		if err != nil {
			t.Fatalf("snappy decode: %v", err)
		}
		if err := decoded.Unmarshal(raw); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	metrics := telemetry.NewMetrics()
	s, err := NewRemoteWriteSender(Options{
		Endpoint:       srv.URL,
		Timeout:        2 * time.Second,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		MaxAttempts:    3,
		Metrics:        metrics,
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	if err := s.Send(context.Background(), sampleBatch()); err != nil {
		t.Fatalf("Send unexpected error: %v", err)
	}

	if gotContentType != "application/x-protobuf" {
		t.Errorf("Content-Type = %q, want application/x-protobuf", gotContentType)
	}
	if gotEncoding != "snappy" {
		t.Errorf("Content-Encoding = %q, want snappy", gotEncoding)
	}
	if gotVersion != "0.1.0" {
		t.Errorf("X-Prometheus-Remote-Write-Version = %q, want 0.1.0", gotVersion)
	}
	if len(decoded.Timeseries) != 2 {
		t.Errorf("decoded timeseries = %d, want 2", len(decoded.Timeseries))
	}
	if got := testutil.ToFloat64(metrics.SamplesSent); got != 2 {
		t.Errorf("SamplesSent = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.SendRetries); got != 0 {
		t.Errorf("SendRetries = %v, want 0", got)
	}
}

func TestRemoteWriteSenderRetries429And5xxThenSucceeds(t *testing.T) {
	var attempts atomic.Int32
	statuses := []int{http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusOK}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx := int(attempts.Add(1)) - 1
		w.WriteHeader(statuses[idx])
	}))
	defer srv.Close()

	var sleeps []time.Duration
	metrics := telemetry.NewMetrics()
	s, err := NewRemoteWriteSender(Options{
		Endpoint:       srv.URL,
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     500 * time.Millisecond,
		MaxAttempts:    4,
		Metrics:        metrics,
		JitterFn:       func(max time.Duration) time.Duration { return max },
		SleepFn: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	if err := s.Send(context.Background(), sampleBatch()); err != nil {
		t.Fatalf("Send unexpected error: %v", err)
	}
	if attempts.Load() != 3 {
		t.Errorf("attempts = %d, want 3", attempts.Load())
	}
	if len(sleeps) != 2 || sleeps[0] != 100*time.Millisecond || sleeps[1] != 200*time.Millisecond {
		t.Errorf("unexpected backoff sequence: %v", sleeps)
	}
	if got := testutil.ToFloat64(metrics.SendRetries); got != 2 {
		t.Errorf("SendRetries = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.SamplesSent); got != 2 {
		t.Errorf("SamplesSent = %v, want 2", got)
	}
}

func TestRemoteWriteSenderPermanent4xxDoesNotRetry(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		http.Error(w, "out of bounds sample", http.StatusBadRequest)
	}))
	defer srv.Close()

	metrics := telemetry.NewMetrics()
	s, err := NewRemoteWriteSender(Options{
		Endpoint:       srv.URL,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		MaxAttempts:    5,
		Metrics:        metrics,
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	err = s.Send(context.Background(), sampleBatch())
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("expected ErrPermanent, got %v", err)
	}
	if attempts.Load() != 1 {
		t.Errorf("attempts = %d, want 1 (no retry on 400)", attempts.Load())
	}
	if got := testutil.ToFloat64(metrics.SamplesRejected); got != 2 {
		t.Errorf("SamplesRejected = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.SendRetries); got != 0 {
		t.Errorf("SendRetries = %v, want 0", got)
	}
}

func TestRemoteWriteSenderRetriesTimeoutAndExhaustsMaxAttempts(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	metrics := telemetry.NewMetrics()
	s, err := NewRemoteWriteSender(Options{
		Endpoint:       srv.URL,
		Timeout:        30 * time.Millisecond,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
		MaxAttempts:    2,
		Metrics:        metrics,
		SleepFn:        func(context.Context, time.Duration) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	err = s.Send(context.Background(), sampleBatch())
	if err == nil {
		t.Fatal("expected timeout error after max attempts, got nil")
	}
	if errors.Is(err, ErrPermanent) {
		t.Errorf("timeout error must not be marked ErrPermanent: %v", err)
	}
	if attempts.Load() != 2 {
		t.Errorf("attempts = %d, want 2", attempts.Load())
	}
	if got := testutil.ToFloat64(metrics.SendRetries); got != 1 {
		t.Errorf("SendRetries = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.SamplesRejected); got != 0 {
		t.Errorf("SamplesRejected = %v, want 0 on transient timeout", got)
	}
}

func TestRemoteWriteSenderRetryAfterCappedAndContextCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "10")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	var sleeps []time.Duration
	s, err := NewRemoteWriteSender(Options{
		Endpoint:       srv.URL,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     2 * time.Second,
		MaxAttempts:    3,
		JitterFn:       func(time.Duration) time.Duration { return 0 },
		SleepFn: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	if err := s.Send(context.Background(), sampleBatch()); err == nil {
		t.Fatal("expected error after exhausting retries, got nil")
	}
	if len(sleeps) != 2 || sleeps[0] != 2*time.Second || sleeps[1] != 2*time.Second {
		t.Errorf("expected Retry-After capped at MaxBackoff (2s), got %v", sleeps)
	}

	// Verify real sleepWithContext cancellation & completion plus fullJitter bounds.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sleepWithContext(ctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Errorf("sleepWithContext canceled = %v, want context.Canceled", err)
	}
	if err := sleepWithContext(context.Background(), time.Millisecond); err != nil {
		t.Errorf("sleepWithContext completion = %v, want nil", err)
	}
	for i := 0; i < 10; i++ {
		if j := fullJitter(50 * time.Millisecond); j < 0 || j > 50*time.Millisecond {
			t.Fatalf("fullJitter out of bounds: %v", j)
		}
	}
}

func TestPermanentErrorFormattingAndUnwrap(t *testing.T) {
	e1 := &PermanentError{StatusCode: http.StatusBadRequest, Body: "bad label"}
	if !strings.Contains(e1.Error(), "400") || !strings.Contains(e1.Error(), "bad label") {
		t.Errorf("unexpected PermanentError.Error(): %q", e1.Error())
	}
	if !errors.Is(e1, ErrPermanent) {
		t.Error("expected e1 to unwrap to ErrPermanent")
	}

	inner := errors.New("encode boom")
	e2 := &PermanentError{Err: inner}
	if !strings.Contains(e2.Error(), "encode boom") {
		t.Errorf("unexpected PermanentError.Error(): %q", e2.Error())
	}
	if !errors.Is(e2, ErrPermanent) || !errors.Is(e2, inner) {
		t.Error("expected e2 to unwrap to both ErrPermanent and inner")
	}

	e3 := &PermanentError{StatusCode: http.StatusForbidden}
	if e3.Error() != "permanent remote write error (status 403)" {
		t.Errorf("unexpected PermanentError(no body).Error(): %q", e3.Error())
	}
	e4 := &PermanentError{}
	if e4.Error() != ErrPermanent.Error() {
		t.Errorf("unexpected empty PermanentError.Error(): %q", e4.Error())
	}
}

func TestRemoteWriteSenderValidationAndEdgeCases(t *testing.T) {
	if _, err := NewRemoteWriteSender(Options{Endpoint: "   "}); err == nil {
		t.Fatal("expected error for empty endpoint")
	}

	// Empty sample batch is a no-op.
	s, err := NewRemoteWriteSender(Options{
		Endpoint:       "http://127.0.0.1:9090/api/v1/write",
		InitialBackoff: 50 * time.Millisecond,
		MaxBackoff:     10 * time.Millisecond, // clamped up to InitialBackoff
		MaxAttempts:    3,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}
	if s.maxBackoff != 50*time.Millisecond {
		t.Errorf("maxBackoff = %s, want 50ms", s.maxBackoff)
	}
	if err := s.Send(context.Background(), nil); err != nil {
		t.Fatalf("Send(nil) = %v, want nil", err)
	}

	// Pre-canceled context returns ctx.Err() before sending.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Send(canceledCtx, sampleBatch()); !errors.Is(err, context.Canceled) {
		t.Errorf("Send(canceled) = %v, want context.Canceled", err)
	}

	// Invalid request URL fails permanently during request construction.
	badSender, err := NewRemoteWriteSender(Options{
		Endpoint: "http://127.0.0.1\x7f/write",
		Metrics:  telemetry.NewMetrics(),
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender(bad url): %v", err)
	}
	if err := badSender.Send(context.Background(), sampleBatch()); !errors.Is(err, ErrPermanent) {
		t.Errorf("Send(bad url) = %v, want ErrPermanent", err)
	}

	// Unexpected 3xx status is treated as transient and sleep errors abort retries.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusMultipleChoices)
	}))
	defer srv.Close()

	sleepCancel := errors.New("sleep interrupted")
	s300, err := NewRemoteWriteSender(Options{
		Endpoint:       srv.URL,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     15 * time.Millisecond,
		MaxAttempts:    4,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		SleepFn: func(context.Context, time.Duration) error {
			return sleepCancel
		},
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender(300): %v", err)
	}
	if err := s300.Send(context.Background(), sampleBatch()); !errors.Is(err, sleepCancel) {
		t.Errorf("Send(300) = %v, want sleepCancel", err)
	}

	// Verify nextWait ceiling clamp, uncapped Retry-After, parseRetryAfter invalid inputs, fullJitter(0), and sleepWithContext(0).
	if w := s300.nextWait(5, 0); w > 15*time.Millisecond {
		t.Errorf("nextWait(5, 0) = %s, want <= 15ms", w)
	}
	if w := s300.nextWait(1, 12*time.Millisecond); w < 12*time.Millisecond || w > 15*time.Millisecond {
		t.Errorf("nextWait(1, 12ms) = %s, want in [12ms, 15ms]", w)
	}
	for _, raw := range []string{"", "0", "-5", "abc"} {
		if d := parseRetryAfter(raw); d != 0 {
			t.Errorf("parseRetryAfter(%q) = %s, want 0", raw, d)
		}
	}
	if j := fullJitter(0); j != 0 {
		t.Errorf("fullJitter(0) = %s, want 0", j)
	}
	if err := sleepWithContext(context.Background(), 0); err != nil {
		t.Errorf("sleepWithContext(0) = %v, want nil", err)
	}

	// Invalid sample fails EncodeWriteRequest inside Send and increments SamplesRejected.
	badSampleMetrics := telemetry.NewMetrics()
	sReject, err := NewRemoteWriteSender(Options{
		Endpoint: srv.URL,
		Metrics:  badSampleMetrics,
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}
	if err := sReject.Send(context.Background(), []collector.Sample{{Name: ""}}); !errors.Is(err, ErrPermanent) {
		t.Errorf("Send(invalid sample) = %v, want ErrPermanent", err)
	}
	if got := testutil.ToFloat64(badSampleMetrics.SamplesRejected); got != 1 {
		t.Errorf("SamplesRejected = %v, want 1", got)
	}

	// Context canceled while sendOnce is in-flight returns ctx.Err() without sleeping.
	inFlightCtx, cancelInFlight := context.WithCancel(context.Background())
	srvCancel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cancelInFlight()
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srvCancel.Close()

	sInFlight, err := NewRemoteWriteSender(Options{
		Endpoint:       srvCancel.URL,
		InitialBackoff: time.Second,
		MaxBackoff:     time.Second,
		MaxAttempts:    3,
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender(inFlight): %v", err)
	}
	if err := sInFlight.Send(inFlightCtx, sampleBatch()); !errors.Is(err, context.Canceled) {
		t.Errorf("Send(canceled in-flight) = %v, want context.Canceled", err)
	}
}
