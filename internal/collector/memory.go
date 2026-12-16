package collector

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/shirou/gopsutil/v4/mem"
)

const (
	// MetricMemoryTotalBytes is the total physical memory in bytes.
	MetricMemoryTotalBytes = "pulse_memory_total_bytes"
	// MetricMemoryUsedBytes is the memory used in bytes.
	MetricMemoryUsedBytes = "pulse_memory_used_bytes"
	// MetricMemoryAvailableBytes is the memory available for allocation in bytes.
	MetricMemoryAvailableBytes = "pulse_memory_available_bytes"
	// MetricMemoryUtilizationPercent is the percentage of memory currently used.
	MetricMemoryUtilizationPercent = "pulse_memory_utilization_percent"
)

// VirtualMemoryFunc abstracts gopsutil's mem.VirtualMemoryWithContext for testing.
type VirtualMemoryFunc func(ctx context.Context) (*mem.VirtualMemoryStat, error)

// MemoryCollector gathers host virtual memory statistics.
type MemoryCollector struct {
	hostID string
	memFn  VirtualMemoryFunc
}

// NewMemoryCollector creates a MemoryCollector backed by gopsutil/v4.
func NewMemoryCollector(hostID string) *MemoryCollector {
	return NewMemoryCollectorWithFunc(hostID, mem.VirtualMemoryWithContext)
}

// NewMemoryCollectorWithFunc creates a MemoryCollector using a custom stats provider.
func NewMemoryCollectorWithFunc(hostID string, fn VirtualMemoryFunc) *MemoryCollector {
	return &MemoryCollector{
		hostID: hostID,
		memFn:  fn,
	}
}

// Name returns the collector identifier.
func (c *MemoryCollector) Name() string {
	return "memory"
}

// Collect samples total, used, available, and utilization percentage for host memory.
func (c *MemoryCollector) Collect(ctx context.Context) ([]Sample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.hostID == "" {
		return nil, fmt.Errorf("memory collector: host identifier is required")
	}
	if c.memFn == nil {
		return nil, fmt.Errorf("memory collector: memory provider is nil")
	}

	stat, err := c.memFn(ctx)
	if err != nil {
		return nil, fmt.Errorf("memory collector: sample virtual memory: %w", err)
	}
	if stat == nil {
		return nil, fmt.Errorf("memory collector: gopsutil returned nil memory stat")
	}
	if math.IsNaN(stat.UsedPercent) || math.IsInf(stat.UsedPercent, 0) {
		return nil, fmt.Errorf("memory collector: invalid utilization value %v", stat.UsedPercent)
	}

	now := time.Now().UTC()
	return []Sample{
		NewSample(MetricMemoryTotalBytes, MetricGauge, float64(stat.Total), now, c.hostID, nil),
		NewSample(MetricMemoryUsedBytes, MetricGauge, float64(stat.Used), now, c.hostID, nil),
		NewSample(MetricMemoryAvailableBytes, MetricGauge, float64(stat.Available), now, c.hostID, nil),
		NewSample(MetricMemoryUtilizationPercent, MetricGauge, stat.UsedPercent, now, c.hostID, nil),
	}, nil
}
