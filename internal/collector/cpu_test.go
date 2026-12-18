package collector

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestCPUCollectorCollect(t *testing.T) {
	var gotInterval time.Duration
	var gotPercpu bool

	c := NewCPUCollectorWithFunc("node-01", 250*time.Millisecond, func(ctx context.Context, interval time.Duration, percpu bool) ([]float64, error) {
		gotInterval = interval
		gotPercpu = percpu
		return []float64{42.75}, nil
	})

	if c.Name() != "cpu" {
		t.Fatalf("Name() = %q, want %q", c.Name(), "cpu")
	}

	before := time.Now().UTC()
	samples, err := c.Collect(context.Background())
	after := time.Now().UTC()

	if err != nil {
		t.Fatalf("Collect() unexpected error: %v", err)
	}
	if gotInterval != 250*time.Millisecond {
		t.Errorf("interval passed to provider = %s, want 250ms", gotInterval)
	}
	if gotPercpu {
		t.Errorf("percpu = true, want false for aggregate host CPU")
	}
	if len(samples) != 1 {
		t.Fatalf("len(samples) = %d, want 1", len(samples))
	}

	s := samples[0]
	if s.Name != MetricCPUUtilizationPercent {
		t.Errorf("Name = %q, want %q", s.Name, MetricCPUUtilizationPercent)
	}
	if s.Type != MetricGauge {
		t.Errorf("Type = %q, want %q", s.Type, MetricGauge)
	}
	if s.Value != 42.75 {
		t.Errorf("Value = %v, want 42.75", s.Value)
	}
	if s.Labels["host"] != "node-01" {
		t.Errorf("Labels[host] = %q, want %q", s.Labels["host"], "node-01")
	}
	if s.Timestamp.Location() != time.UTC {
		t.Errorf("Timestamp location = %v, want UTC", s.Timestamp.Location())
	}
	if s.Timestamp.Before(before) || s.Timestamp.After(after) {
		t.Errorf("Timestamp %s outside [%s, %s]", s.Timestamp, before, after)
	}
}

func TestCPUCollectorErrors(t *testing.T) {
	tests := []struct {
		name      string
		hostID    string
		ctxFn     func() context.Context
		percentFn CPUPercentFunc
	}{
		{
			name:   "cancelled context",
			hostID: "node-01",
			ctxFn: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			percentFn: func(context.Context, time.Duration, bool) ([]float64, error) {
				t.Fatal("percentFn should not be called when context is already cancelled")
				return nil, nil
			},
		},
		{
			name:   "empty host id",
			hostID: "",
			ctxFn:  context.Background,
			percentFn: func(context.Context, time.Duration, bool) ([]float64, error) {
				return []float64{10.0}, nil
			},
		},
		{
			name:      "nil provider",
			hostID:    "node-01",
			ctxFn:     context.Background,
			percentFn: nil,
		},
		{
			name:   "provider error",
			hostID: "node-01",
			ctxFn:  context.Background,
			percentFn: func(context.Context, time.Duration, bool) ([]float64, error) {
				return nil, errors.New("proc stat unreadable")
			},
		},
		{
			name:   "empty slice returned",
			hostID: "node-01",
			ctxFn:  context.Background,
			percentFn: func(context.Context, time.Duration, bool) ([]float64, error) {
				return []float64{}, nil
			},
		},
		{
			name:   "NaN value returned",
			hostID: "node-01",
			ctxFn:  context.Background,
			percentFn: func(context.Context, time.Duration, bool) ([]float64, error) {
				return []float64{math.NaN()}, nil
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewCPUCollectorWithFunc(tc.hostID, 10*time.Millisecond, tc.percentFn)
			if _, err := c.Collect(tc.ctxFn()); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestCPUCollectorLiveGopsutil(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c := NewCPUCollector("test-host", 0)
	if c.sampleInterval != defaultCPUSampleInterval {
		t.Errorf("default sampleInterval = %s, want %s", c.sampleInterval, defaultCPUSampleInterval)
	}
	c.sampleInterval = 100 * time.Millisecond
	samples, err := c.Collect(ctx)
	if err != nil {
		t.Fatalf("live CPU collection failed: %v", err)
	}
	if len(samples) != 1 {
		t.Fatalf("len(samples) = %d, want 1", len(samples))
	}
	if samples[0].Value < 0 || samples[0].Value > 100 {
		t.Errorf("live CPU percentage %v out of [0, 100]", samples[0].Value)
	}
}
