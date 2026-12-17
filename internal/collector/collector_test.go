package collector

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type stubCollector struct {
	name    string
	samples []Sample
	err     error
	delay   time.Duration
	panicV  any
}

func (s *stubCollector) Name() string {
	return s.name
}

func (s *stubCollector) Collect(ctx context.Context) ([]Sample, error) {
	if s.panicV != nil {
		panic(s.panicV)
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return s.samples, nil
}

func TestCollectAllIsolatesFailuresAndPanics(t *testing.T) {
	now := time.Now().UTC()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	collectors := []Collector{
		&stubCollector{
			name: "failing",
			err:  errors.New("disk read failed"),
		},
		&stubCollector{
			name:   "panicking",
			panicV: "unexpected nil pointer",
		},
		&stubCollector{
			name: "healthy",
			samples: []Sample{
				NewSample(MetricCPUUtilizationPercent, MetricGauge, 25.0, now, "host-1", nil),
			},
		},
	}

	samples, failures := CollectAll(context.Background(), collectors, logger)
	if len(failures) != 2 {
		t.Errorf("len(failures) = %d, want 2", len(failures))
	}
	if len(failures) >= 2 && (failures[0].Collector != "failing" || failures[1].Collector != "panicking") {
		t.Errorf("unexpected failure names: %+v", failures)
	}
	if len(samples) != 1 {
		t.Fatalf("len(samples) = %d, want 1", len(samples))
	}
	if samples[0].Value != 25.0 {
		t.Errorf("samples[0].Value = %v, want 25.0", samples[0].Value)
	}
}

func TestCollectAllRunsConcurrently(t *testing.T) {
	now := time.Now().UTC()
	collectors := []Collector{
		&stubCollector{
			name:    "c1",
			delay:   60 * time.Millisecond,
			samples: []Sample{NewSample("m1", MetricGauge, 1, now, "h", nil)},
		},
		&stubCollector{
			name:    "c2",
			delay:   60 * time.Millisecond,
			samples: []Sample{NewSample("m2", MetricGauge, 2, now, "h", nil)},
		},
		&stubCollector{
			name:    "c3",
			delay:   60 * time.Millisecond,
			samples: []Sample{NewSample("m3", MetricGauge, 3, now, "h", nil)},
		},
	}

	start := time.Now()
	samples, failures := CollectAll(context.Background(), collectors, nil)
	elapsed := time.Since(start)

	if len(failures) != 0 {
		t.Fatalf("len(failures) = %d, want 0", len(failures))
	}
	if len(samples) != 3 {
		t.Fatalf("len(samples) = %d, want 3", len(samples))
	}
	// Sequential execution would take >= 180ms; concurrent execution should finish well under 150ms.
	if elapsed >= 150*time.Millisecond {
		t.Errorf("CollectAll took %s, expected concurrent execution < 150ms", elapsed)
	}
	// Verify deterministic ordering by collector slice index.
	for i, wantName := range []string{"m1", "m2", "m3"} {
		if samples[i].Name != wantName {
			t.Errorf("samples[%d].Name = %q, want %q", i, samples[i].Name, wantName)
		}
	}
}

func TestCollectAllEmptyAndCanceledContext(t *testing.T) {
	samples, failures := CollectAll(context.Background(), nil, nil)
	if len(samples) != 0 || len(failures) != 0 {
		t.Fatalf("expected empty result for nil collectors, got samples=%d failures=%d", len(samples), len(failures))
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	samples, failures = CollectAll(ctx, []Collector{&stubCollector{name: "c1"}}, nil)
	if len(samples) != 0 || len(failures) != 1 || !errors.Is(failures[0].Err, context.Canceled) {
		t.Fatalf("expected context.Canceled failure, got samples=%d failures=%+v", len(samples), failures)
	}
}
