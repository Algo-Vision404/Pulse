package collector

import (
	"maps"
	"time"
)

// MetricType classifies how a metric value should be interpreted by Prometheus.
type MetricType string

const (
	// MetricGauge represents a value that can arbitrarily go up and down (e.g., CPU %, memory bytes).
	MetricGauge MetricType = "gauge"
	// MetricCounter represents a cumulative monotonically increasing value (e.g., bytes transmitted).
	MetricCounter MetricType = "counter"
)

// Sample is a single timestamped metric observation produced by a collector.
type Sample struct {
	Name      string
	Type      MetricType
	Value     float64
	Timestamp time.Time
	Labels    map[string]string
}

// NewSample constructs a normalized Sample with a UTC timestamp and a defensive copy of labels
// that always includes the "host" identifier.
func NewSample(
	name string,
	metricType MetricType,
	value float64,
	ts time.Time,
	hostID string,
	extraLabels map[string]string,
) Sample {
	labels := make(map[string]string, len(extraLabels)+1)
	if len(extraLabels) > 0 {
		maps.Copy(labels, extraLabels)
	}
	labels["host"] = hostID

	return Sample{
		Name:      name,
		Type:      metricType,
		Value:     value,
		Timestamp: ts.UTC(),
		Labels:    labels,
	}
}
