package collector

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/mem"
)

func TestMemoryCollectorCollect(t *testing.T) {
	c := NewMemoryCollectorWithFunc("node-01", func(context.Context) (*mem.VirtualMemoryStat, error) {
		return &mem.VirtualMemoryStat{
			Total:       16_000_000_000,
			Used:        6_000_000_000,
			Available:   10_000_000_000,
			UsedPercent: 37.5,
		}, nil
	})

	if c.Name() != "memory" {
		t.Fatalf("Name() = %q, want %q", c.Name(), "memory")
	}

	before := time.Now().UTC()
	samples, err := c.Collect(context.Background())
	after := time.Now().UTC()
	if err != nil {
		t.Fatalf("Collect() unexpected error: %v", err)
	}
	if len(samples) != 4 {
		t.Fatalf("len(samples) = %d, want 4", len(samples))
	}

	expected := map[string]float64{
		MetricMemoryTotalBytes:         16_000_000_000,
		MetricMemoryUsedBytes:          6_000_000_000,
		MetricMemoryAvailableBytes:     10_000_000_000,
		MetricMemoryUtilizationPercent: 37.5,
	}

	for _, s := range samples {
		wantVal, ok := expected[s.Name]
		if !ok {
			t.Errorf("unexpected metric %q", s.Name)
			continue
		}
		if s.Value != wantVal {
			t.Errorf("%s Value = %v, want %v", s.Name, s.Value, wantVal)
		}
		if s.Type != MetricGauge {
			t.Errorf("%s Type = %q, want %q", s.Name, s.Type, MetricGauge)
		}
		if s.Labels["host"] != "node-01" {
			t.Errorf("%s Labels[host] = %q, want %q", s.Name, s.Labels["host"], "node-01")
		}
		if s.Timestamp.Location() != time.UTC || s.Timestamp.Before(before) || s.Timestamp.After(after) {
			t.Errorf("%s Timestamp %s outside expected UTC range [%s, %s]", s.Name, s.Timestamp, before, after)
		}
		delete(expected, s.Name)
	}
	if len(expected) != 0 {
		t.Errorf("missing expected metrics: %v", expected)
	}
}

func TestMemoryCollectorErrors(t *testing.T) {
	tests := []struct {
		name   string
		hostID string
		ctxFn  func() context.Context
		memFn  VirtualMemoryFunc
	}{
		{
			name:   "cancelled context",
			hostID: "node-01",
			ctxFn: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			memFn: func(context.Context) (*mem.VirtualMemoryStat, error) {
				t.Fatal("memFn should not be called when context is cancelled")
				return nil, nil
			},
		},
		{
			name:   "empty host id",
			hostID: "",
			ctxFn:  context.Background,
			memFn: func(context.Context) (*mem.VirtualMemoryStat, error) {
				return &mem.VirtualMemoryStat{}, nil
			},
		},
		{
			name:   "nil provider",
			hostID: "node-01",
			ctxFn:  context.Background,
			memFn:  nil,
		},
		{
			name:   "provider error",
			hostID: "node-01",
			ctxFn:  context.Background,
			memFn: func(context.Context) (*mem.VirtualMemoryStat, error) {
				return nil, errors.New("proc meminfo unreadable")
			},
		},
		{
			name:   "nil stat returned",
			hostID: "node-01",
			ctxFn:  context.Background,
			memFn: func(context.Context) (*mem.VirtualMemoryStat, error) {
				return nil, nil
			},
		},
		{
			name:   "NaN utilization",
			hostID: "node-01",
			ctxFn:  context.Background,
			memFn: func(context.Context) (*mem.VirtualMemoryStat, error) {
				return &mem.VirtualMemoryStat{UsedPercent: math.NaN()}, nil
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMemoryCollectorWithFunc(tc.hostID, tc.memFn)
			if _, err := c.Collect(tc.ctxFn()); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestMemoryCollectorLiveGopsutil(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c := NewMemoryCollector("test-host")
	samples, err := c.Collect(ctx)
	if err != nil {
		t.Fatalf("live memory collection failed: %v", err)
	}
	if len(samples) != 4 {
		t.Fatalf("len(samples) = %d, want 4", len(samples))
	}
	for _, s := range samples {
		if s.Name == MetricMemoryTotalBytes && s.Value <= 0 {
			t.Errorf("expected positive total memory, got %v", s.Value)
		}
		if s.Name == MetricMemoryUtilizationPercent && (s.Value < 0 || s.Value > 100) {
			t.Errorf("memory utilization %v out of [0, 100]", s.Value)
		}
	}
}
