package collector

import (
	"context"
	"errors"
	"testing"

	"github.com/shirou/gopsutil/v4/net"
)

func TestNetworkCollectorCollect(t *testing.T) {
	c := NewNetworkCollectorWithFunc("node-01", func(_ context.Context, pernic bool) ([]net.IOCountersStat, error) {
		if !pernic {
			t.Fatalf("expected pernic=true")
		}
		return []net.IOCountersStat{
			{Name: "eth0", BytesRecv: 12345, BytesSent: 67890},
			{Name: "  ", BytesRecv: 1, BytesSent: 1}, // Blank name skipped
			{Name: "lo", BytesRecv: 500, BytesSent: 500},
		}, nil
	})

	if c.Name() != "network" {
		t.Fatalf("Name() = %q, want %q", c.Name(), "network")
	}

	samples, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() unexpected error: %v", err)
	}
	if len(samples) != 4 {
		t.Fatalf("len(samples) = %d, want 4", len(samples))
	}

	if samples[0].Name != MetricNetworkReceiveBytesTotal || samples[0].Value != 12345 || samples[0].Labels["interface"] != "eth0" || samples[0].Type != MetricCounter {
		t.Errorf("unexpected sample[0]: %+v", samples[0])
	}
	if samples[1].Name != MetricNetworkTransmitBytesTotal || samples[1].Value != 67890 || samples[1].Labels["interface"] != "eth0" || samples[1].Type != MetricCounter {
		t.Errorf("unexpected sample[1]: %+v", samples[1])
	}
	if samples[2].Labels["interface"] != "lo" || samples[3].Labels["interface"] != "lo" {
		t.Errorf("expected lo samples, got %+v and %+v", samples[2], samples[3])
	}
}

func TestNetworkCollectorErrors(t *testing.T) {
	tests := []struct {
		name       string
		hostID     string
		countersFn NetIOCountersFunc
	}{
		{
			name:   "empty host id",
			hostID: "",
			countersFn: func(context.Context, bool) ([]net.IOCountersStat, error) {
				return nil, nil
			},
		},
		{
			name:       "nil provider",
			hostID:     "node-01",
			countersFn: nil,
		},
		{
			name:   "provider error",
			hostID: "node-01",
			countersFn: func(context.Context, bool) ([]net.IOCountersStat, error) {
				return nil, errors.New("proc net dev unreadable")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewNetworkCollectorWithFunc(tc.hostID, tc.countersFn)
			if _, err := c.Collect(context.Background()); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	cCanceled := NewNetworkCollector("node-01")
	if _, err := cCanceled.Collect(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Errorf("Collect(canceled) = %v, want context.Canceled", err)
	}
}

func TestNetworkCollectorLiveGopsutil(t *testing.T) {
	c := NewNetworkCollector("test-host")
	samples, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("live network collection failed: %v", err)
	}
	if len(samples) == 0 {
		t.Fatal("expected at least one network interface sample from live system")
	}
	for _, s := range samples {
		if s.Labels["interface"] == "" {
			t.Errorf("sample %s missing interface label", s.Name)
		}
	}
}
