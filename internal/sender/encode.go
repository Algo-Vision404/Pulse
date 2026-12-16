package sender

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"

	"github.com/kop/pulse/internal/collector"
)

// EncodeWriteRequest converts internal collector samples into a Prometheus Remote Write 1.0
// WriteRequest. Labels are sorted lexicographically per series, samples within each series
// are ordered by timestamp ascending, and series are sorted deterministically.
func EncodeWriteRequest(samples []collector.Sample) (*prompb.WriteRequest, error) {
	if len(samples) == 0 {
		return &prompb.WriteRequest{}, nil
	}

	type seriesEntry struct {
		labels  []prompb.Label
		samples []prompb.Sample
	}

	seriesMap := make(map[string]*seriesEntry, len(samples))
	metadataMap := make(map[string]prompb.MetricMetadata_MetricType)

	for i, s := range samples {
		if strings.TrimSpace(s.Name) == "" {
			return nil, fmt.Errorf("sample[%d]: metric name must not be empty", i)
		}
		if math.IsNaN(s.Value) || math.IsInf(s.Value, 0) {
			return nil, fmt.Errorf("sample[%d] (%s): invalid float value %v", i, s.Name, s.Value)
		}

		labels := buildSortedLabels(s.Name, s.Labels)
		key := seriesKey(labels)

		entry, exists := seriesMap[key]
		if !exists {
			entry = &seriesEntry{labels: labels}
			seriesMap[key] = entry
		}
		entry.samples = append(entry.samples, prompb.Sample{
			Value:     s.Value,
			Timestamp: s.Timestamp.UnixMilli(),
		})

		if _, ok := metadataMap[s.Name]; !ok {
			metadataMap[s.Name] = toProtoMetricType(s.Type)
		}
	}

	keys := make([]string, 0, len(seriesMap))
	for k := range seriesMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	timeseries := make([]prompb.TimeSeries, 0, len(keys))
	for _, k := range keys {
		entry := seriesMap[k]
		sort.SliceStable(entry.samples, func(i, j int) bool {
			return entry.samples[i].Timestamp < entry.samples[j].Timestamp
		})
		timeseries = append(timeseries, prompb.TimeSeries{
			Labels:  entry.labels,
			Samples: entry.samples,
		})
	}

	metaNames := make([]string, 0, len(metadataMap))
	for name := range metadataMap {
		metaNames = append(metaNames, name)
	}
	sort.Strings(metaNames)

	metadata := make([]prompb.MetricMetadata, 0, len(metaNames))
	for _, name := range metaNames {
		metadata = append(metadata, prompb.MetricMetadata{
			Type:             metadataMap[name],
			MetricFamilyName: name,
		})
	}

	return &prompb.WriteRequest{
		Timeseries: timeseries,
		Metadata:   metadata,
	}, nil
}

// MarshalAndCompress serializes a WriteRequest to protobuf and compresses it using
// block Snappy encoding as required by Prometheus Remote Write 1.0.
func MarshalAndCompress(req *prompb.WriteRequest) ([]byte, error) {
	if req == nil {
		return nil, fmt.Errorf("write request must not be nil")
	}
	raw, err := req.Marshal()
	if err != nil {
		return nil, fmt.Errorf("marshal write request: %w", err)
	}
	return snappy.Encode(nil, raw), nil
}

func buildSortedLabels(metricName string, extra map[string]string) []prompb.Label {
	labels := make([]prompb.Label, 0, len(extra)+1)
	labels = append(labels, prompb.Label{
		Name:  "__name__",
		Value: metricName,
	})

	for k, v := range extra {
		if k == "" || k == "__name__" || v == "" {
			continue
		}
		labels = append(labels, prompb.Label{
			Name:  k,
			Value: v,
		})
	}

	sort.Slice(labels, func(i, j int) bool {
		return labels[i].Name < labels[j].Name
	})
	return labels
}

func seriesKey(labels []prompb.Label) string {
	var b strings.Builder
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(0x01)
		}
		b.WriteString(l.Name)
		b.WriteByte(0x00)
		b.WriteString(l.Value)
	}
	return b.String()
}

func toProtoMetricType(t collector.MetricType) prompb.MetricMetadata_MetricType {
	switch t {
	case collector.MetricCounter:
		return prompb.MetricMetadata_COUNTER
	case collector.MetricGauge:
		return prompb.MetricMetadata_GAUGE
	default:
		return prompb.MetricMetadata_UNKNOWN
	}
}
