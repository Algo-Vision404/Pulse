package collector

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v4/disk"
)

const (
	// MetricDiskTotalBytes is the total filesystem capacity in bytes.
	MetricDiskTotalBytes = "pulse_disk_total_bytes"
	// MetricDiskUsedBytes is the used filesystem space in bytes.
	MetricDiskUsedBytes = "pulse_disk_used_bytes"
	// MetricDiskAvailableBytes is the available filesystem space in bytes.
	MetricDiskAvailableBytes = "pulse_disk_available_bytes"
	// MetricDiskUtilizationPercent is the percentage of filesystem capacity used.
	MetricDiskUtilizationPercent = "pulse_disk_utilization_percent"
)

var ignoredFstypes = map[string]struct{}{
	"autofs":   {},
	"cgroup":   {},
	"cgroup2":  {},
	"devtmpfs": {},
	"overlay":  {},
	"proc":     {},
	"squashfs": {},
	"sysfs":    {},
	"tmpfs":    {},
}

// PartitionsFunc abstracts gopsutil's disk.PartitionsWithContext for testing.
type PartitionsFunc func(ctx context.Context, all bool) ([]disk.PartitionStat, error)

// DiskUsageFunc abstracts gopsutil's disk.UsageWithContext for testing.
type DiskUsageFunc func(ctx context.Context, path string) (*disk.UsageStat, error)

// DiskCollector gathers filesystem capacity and utilization metrics across mounted partitions.
type DiskCollector struct {
	hostID       string
	partitionsFn PartitionsFunc
	usageFn      DiskUsageFunc
	logger       *slog.Logger
}

// NewDiskCollector creates a DiskCollector backed by gopsutil/v4.
func NewDiskCollector(hostID string, logger *slog.Logger) *DiskCollector {
	return NewDiskCollectorWithFuncs(hostID, disk.PartitionsWithContext, disk.UsageWithContext, logger)
}

// NewDiskCollectorWithFuncs creates a DiskCollector with custom partition and usage providers.
func NewDiskCollectorWithFuncs(
	hostID string,
	partitionsFn PartitionsFunc,
	usageFn DiskUsageFunc,
	logger *slog.Logger,
) *DiskCollector {
	return &DiskCollector{
		hostID:       hostID,
		partitionsFn: partitionsFn,
		usageFn:      usageFn,
		logger:       logger,
	}
}

// Name returns the collector identifier.
func (c *DiskCollector) Name() string {
	return "disk"
}

// Collect gathers disk capacity and utilization samples for all accessible physical mounts.
func (c *DiskCollector) Collect(ctx context.Context) ([]Sample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.hostID == "" {
		return nil, fmt.Errorf("disk collector: host identifier is required")
	}
	if c.partitionsFn == nil || c.usageFn == nil {
		return nil, fmt.Errorf("disk collector: partition or usage provider is nil")
	}

	partitions, err := c.partitionsFn(ctx, false)
	if err != nil {
		return nil, fmt.Errorf("disk collector: list partitions: %w", err)
	}

	seen := make(map[string]struct{}, len(partitions))
	var samples []Sample
	var candidateCount int
	var lastUsageErr error

	for _, p := range partitions {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		mountpoint := strings.TrimSpace(p.Mountpoint)
		if mountpoint == "" {
			continue
		}
		if _, skip := ignoredFstypes[strings.ToLower(strings.TrimSpace(p.Fstype))]; skip {
			continue
		}
		if _, dup := seen[mountpoint]; dup {
			continue
		}
		seen[mountpoint] = struct{}{}
		candidateCount++

		usage, err := c.usageFn(ctx, mountpoint)
		if err != nil {
			lastUsageErr = err
			if c.logger != nil {
				c.logger.Debug("skipping unreadable disk mountpoint",
					slog.String("mountpoint", mountpoint),
					slog.Any("error", err),
				)
			}
			continue
		}
		if usage == nil || usage.Total == 0 {
			continue
		}
		if math.IsNaN(usage.UsedPercent) || math.IsInf(usage.UsedPercent, 0) {
			continue
		}

		labels := map[string]string{
			"mountpoint": mountpoint,
		}
		if dev := strings.TrimSpace(p.Device); dev != "" {
			labels["device"] = dev
		}

		now := time.Now().UTC()
		samples = append(samples,
			NewSample(MetricDiskTotalBytes, MetricGauge, float64(usage.Total), now, c.hostID, labels),
			NewSample(MetricDiskUsedBytes, MetricGauge, float64(usage.Used), now, c.hostID, labels),
			NewSample(MetricDiskAvailableBytes, MetricGauge, float64(usage.Free), now, c.hostID, labels),
			NewSample(MetricDiskUtilizationPercent, MetricGauge, usage.UsedPercent, now, c.hostID, labels),
		)
	}

	if candidateCount > 0 && len(samples) == 0 && lastUsageErr != nil {
		return nil, fmt.Errorf("disk collector: failed to read usage for any partition: %w", lastUsageErr)
	}

	return samples, nil
}
