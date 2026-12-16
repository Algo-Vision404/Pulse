package collector

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
)

const (
	// MetricCPUUtilizationPercent is the Prometheus metric name for aggregate CPU utilization.
	MetricCPUUtilizationPercent = "pulse_cpu_utilization_percent"
	defaultCPUSampleInterval    = 500 * time.Millisecond
)

// CPUPercentFunc abstracts gopsutil's cpu.PercentWithContext for deterministic unit testing.
type CPUPercentFunc func(ctx context.Context, interval time.Duration, percpu bool) ([]float64, error)

// CPUCollector gathers aggregate host CPU utilization percentage.
type CPUCollector struct {
	hostID         string
	sampleInterval time.Duration
	percentFn      CPUPercentFunc
}

// NewCPUCollector creates a CPUCollector backed by gopsutil/v4.
// If sampleInterval is <= 0, it defaults to 500ms so each collection measures a fresh window
// without relying on gopsutil's package-global previous-call state.
func NewCPUCollector(hostID string, sampleInterval time.Duration) *CPUCollector {
	if sampleInterval <= 0 {
		sampleInterval = defaultCPUSampleInterval
	}
	return NewCPUCollectorWithFunc(hostID, sampleInterval, cpu.PercentWithContext)
}

// NewCPUCollectorWithFunc creates a CPUCollector using a custom percentage provider.
func NewCPUCollectorWithFunc(hostID string, sampleInterval time.Duration, fn CPUPercentFunc) *CPUCollector {
	return &CPUCollector{
		hostID:         hostID,
		sampleInterval: sampleInterval,
		percentFn:      fn,
	}
}

// Name returns the collector identifier.
func (c *CPUCollector) Name() string {
	return "cpu"
}

// Collect samples total CPU utilization across all logical cores and returns a single gauge Sample.
func (c *CPUCollector) Collect(ctx context.Context) ([]Sample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.hostID == "" {
		return nil, fmt.Errorf("cpu collector: host identifier is required")
	}
	if c.percentFn == nil {
		return nil, fmt.Errorf("cpu collector: percent provider is nil")
	}

	percentages, err := c.percentFn(ctx, c.sampleInterval, false)
	if err != nil {
		return nil, fmt.Errorf("cpu collector: sample utilization: %w", err)
	}
	if len(percentages) == 0 {
		return nil, fmt.Errorf("cpu collector: gopsutil returned no CPU utilization values")
	}

	val := percentages[0]
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return nil, fmt.Errorf("cpu collector: invalid utilization value %v", val)
	}

	sample := NewSample(
		MetricCPUUtilizationPercent,
		MetricGauge,
		val,
		time.Now().UTC(),
		c.hostID,
		nil,
	)
	return []Sample{sample}, nil
}
