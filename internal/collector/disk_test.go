package collector

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"testing"

	"github.com/shirou/gopsutil/v4/disk"
)

func TestDiskCollectorCollect(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	partitionsFn := func(context.Context, bool) ([]disk.PartitionStat, error) {
		return []disk.PartitionStat{
			{Device: "/dev/sda1", Mountpoint: "/", Fstype: "ext4"},
			// Duplicate mountpoint should be ignored.
			{Device: "/dev/sda1", Mountpoint: "/", Fstype: "ext4"},
			// Empty mountpoint should be skipped.
			{Device: "/dev/none", Mountpoint: "  ", Fstype: "ext4"},
			// Zero-capacity mountpoint should be skipped.
			{Device: "/dev/zero", Mountpoint: "/mnt/zero", Fstype: "ext4"},
			// NaN UsedPercent mountpoint should be skipped.
			{Device: "/dev/nan", Mountpoint: "/mnt/nan", Fstype: "ext4"},
			// Pseudo filesystem should be skipped.
			{Device: "/dev/loop0", Mountpoint: "/snap/core/1", Fstype: "squashfs"},
			// Unreadable mountpoint should be skipped without failing healthy mounts.
			{Device: "/dev/sr0", Mountpoint: "/mnt/cdrom", Fstype: "iso9660"},
		}, nil
	}

	usageFn := func(_ context.Context, path string) (*disk.UsageStat, error) {
		switch path {
		case "/":
			return &disk.UsageStat{
				Path:        "/",
				Total:       100_000,
				Used:        40_000,
				Free:        60_000,
				UsedPercent: 40.0,
			}, nil
		case "/mnt/cdrom":
			return nil, errors.New("device not ready")
		case "/mnt/zero":
			return &disk.UsageStat{Path: "/mnt/zero", Total: 0}, nil
		case "/mnt/nan":
			return &disk.UsageStat{Path: "/mnt/nan", Total: 100, UsedPercent: math.NaN()}, nil
		default:
			t.Fatalf("unexpected usage lookup for %q", path)
			return nil, nil
		}
	}

	c := NewDiskCollectorWithFuncs("node-01", partitionsFn, usageFn, logger)
	if c.Name() != "disk" {
		t.Fatalf("Name() = %q, want %q", c.Name(), "disk")
	}

	samples, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() unexpected error: %v", err)
	}
	if len(samples) != 4 {
		t.Fatalf("len(samples) = %d, want 4", len(samples))
	}

	expected := map[string]float64{
		MetricDiskTotalBytes:         100_000,
		MetricDiskUsedBytes:          40_000,
		MetricDiskAvailableBytes:     60_000,
		MetricDiskUtilizationPercent: 40.0,
	}

	for _, s := range samples {
		if s.Value != expected[s.Name] {
			t.Errorf("%s Value = %v, want %v", s.Name, s.Value, expected[s.Name])
		}
		if s.Type != MetricGauge {
			t.Errorf("%s Type = %q, want %q", s.Name, s.Type, MetricGauge)
		}
		if s.Labels["host"] != "node-01" {
			t.Errorf("Labels[host] = %q, want %q", s.Labels["host"], "node-01")
		}
		if s.Labels["mountpoint"] != "/" {
			t.Errorf("Labels[mountpoint] = %q, want %q", s.Labels["mountpoint"], "/")
		}
		if s.Labels["device"] != "/dev/sda1" {
			t.Errorf("Labels[device] = %q, want %q", s.Labels["device"], "/dev/sda1")
		}
		delete(expected, s.Name)
	}
	if len(expected) != 0 {
		t.Errorf("missing expected disk metrics: %v", expected)
	}
}

func TestDiskCollectorErrors(t *testing.T) {
	tests := []struct {
		name         string
		hostID       string
		partitionsFn PartitionsFunc
		usageFn      DiskUsageFunc
	}{
		{
			name:   "partitions error",
			hostID: "node-01",
			partitionsFn: func(context.Context, bool) ([]disk.PartitionStat, error) {
				return nil, errors.New("mtab failed")
			},
			usageFn: disk.UsageWithContext,
		},
		{
			name:   "all candidate partitions fail usage",
			hostID: "node-01",
			partitionsFn: func(context.Context, bool) ([]disk.PartitionStat, error) {
				return []disk.PartitionStat{{Device: "/dev/sda1", Mountpoint: "/", Fstype: "ext4"}}, nil
			},
			usageFn: func(context.Context, string) (*disk.UsageStat, error) {
				return nil, errors.New("permission denied")
			},
		},
		{
			name:         "empty host id",
			hostID:       "",
			partitionsFn: disk.PartitionsWithContext,
			usageFn:      disk.UsageWithContext,
		},
		{
			name:         "nil provider",
			hostID:       "node-01",
			partitionsFn: nil,
			usageFn:      nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewDiskCollectorWithFuncs(tc.hostID, tc.partitionsFn, tc.usageFn, nil)
			if _, err := c.Collect(context.Background()); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	cCanceled := NewDiskCollector("node-01", nil)
	if _, err := cCanceled.Collect(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Errorf("Collect(canceled) = %v, want context.Canceled", err)
	}

	loopCtx, cancelLoop := context.WithCancel(context.Background())
	cMidCanceled := NewDiskCollectorWithFuncs(
		"node-01",
		func(context.Context, bool) ([]disk.PartitionStat, error) {
			cancelLoop()
			return []disk.PartitionStat{{Device: "/dev/sda1", Mountpoint: "/", Fstype: "ext4"}}, nil
		},
		disk.UsageWithContext,
		nil,
	)
	if _, err := cMidCanceled.Collect(loopCtx); !errors.Is(err, context.Canceled) {
		t.Errorf("Collect(mid-canceled) = %v, want context.Canceled", err)
	}
}

func TestDiskCollectorLiveGopsutil(t *testing.T) {
	c := NewDiskCollector("test-host", nil)
	samples, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("live disk collection failed: %v", err)
	}
	if len(samples) == 0 {
		t.Fatal("expected at least one disk sample from live system")
	}
	for _, s := range samples {
		if s.Labels["mountpoint"] == "" {
			t.Errorf("sample %s missing mountpoint label", s.Name)
		}
	}
}
