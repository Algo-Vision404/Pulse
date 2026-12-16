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
}

func (s *stubCollector) Name() string {
	return s.name
}

func (s *stubCollector) Collect(context.Context) ([]Sample, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.samples, nil
}

func TestCollectAllIsolatesFailures(t *testing.T) {
	now := time.Now().UTC()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	collectors := []Collector{
		&stubCollector{
			name: "failing",
			err:  errors.New("disk read failed"),
		},
		&stubCollector{
			name: "healthy",
			samples: []Sample{
				NewSample(MetricCPUUtilizationPercent, MetricGauge, 25.0, now, "host-1", nil),
			},
		},
	}

	samples, failures := CollectAll(context.Background(), collectors, logger)
	if failures != 1 {
		t.Errorf("failures = %d, want 1", failures)
	}
	if len(samples) != 1 {
		t.Fatalf("len(samples) = %d, want 1", len(samples))
	}
	if samples[0].Value != 25.0 {
		t.Errorf("samples[0].Value = %v, want 25.0", samples[0].Value)
	}
}
