package collector

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v4/net"
)

const (
	// MetricNetworkReceiveBytesTotal is the cumulative bytes received per interface.
	MetricNetworkReceiveBytesTotal = "pulse_network_receive_bytes_total"
	// MetricNetworkTransmitBytesTotal is the cumulative bytes transmitted per interface.
	MetricNetworkTransmitBytesTotal = "pulse_network_transmit_bytes_total"
)

// NetIOCountersFunc abstracts gopsutil's net.IOCountersWithContext for testing.
type NetIOCountersFunc func(ctx context.Context, pernic bool) ([]net.IOCountersStat, error)

// NetworkCollector gathers per-interface network receive and transmit byte counters.
type NetworkCollector struct {
	hostID     string
	countersFn NetIOCountersFunc
}

// NewNetworkCollector creates a NetworkCollector backed by gopsutil/v4.
func NewNetworkCollector(hostID string) *NetworkCollector {
	return NewNetworkCollectorWithFunc(hostID, net.IOCountersWithContext)
}

// NewNetworkCollectorWithFunc creates a NetworkCollector using a custom counter provider.
func NewNetworkCollectorWithFunc(hostID string, fn NetIOCountersFunc) *NetworkCollector {
	return &NetworkCollector{
		hostID:     hostID,
		countersFn: fn,
	}
}

// Name returns the collector identifier.
func (c *NetworkCollector) Name() string {
	return "network"
}

// Collect samples receive and transmit byte totals for each named network interface.
func (c *NetworkCollector) Collect(ctx context.Context) ([]Sample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.hostID == "" {
		return nil, fmt.Errorf("network collector: host identifier is required")
	}
	if c.countersFn == nil {
		return nil, fmt.Errorf("network collector: counters provider is nil")
	}

	counters, err := c.countersFn(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("network collector: sample io counters: %w", err)
	}

	now := time.Now().UTC()
	samples := make([]Sample, 0, len(counters)*2)

	for _, stat := range counters {
		iface := strings.TrimSpace(stat.Name)
		if iface == "" {
			continue
		}

		labels := map[string]string{
			"interface": iface,
		}
		samples = append(samples,
			NewSample(MetricNetworkReceiveBytesTotal, MetricCounter, float64(stat.BytesRecv), now, c.hostID, labels),
			NewSample(MetricNetworkTransmitBytesTotal, MetricCounter, float64(stat.BytesSent), now, c.hostID, labels),
		)
	}

	return samples, nil
}
