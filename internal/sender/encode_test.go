package sender

import (
	"math"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"

	"github.com/kop/pulse/internal/collector"
)

func TestEncodeAndCompressWriteRequest(t *testing.T) {
	t2 := time.Unix(1700000020, 0).UTC()
	t1 := time.Unix(1700000010, 0).UTC()

	samples := []collector.Sample{
		// Deliberately out of order to verify per-series timestamp sorting.
		collector.NewSample(collector.MetricCPUUtilizationPercent, collector.MetricGauge, 30.5, t2, "node-1", nil),
		collector.NewSample(collector.MetricCPUUtilizationPercent, collector.MetricGauge, 15.0, t1, "node-1", nil),
		collector.NewSample(collector.MetricNetworkReceiveBytesTotal, collector.MetricCounter, 1024, t1, "node-1", map[string]string{
			"interface": "eth0",
		}),
	}

	req, err := EncodeWriteRequest(samples)
	if err != nil {
		t.Fatalf("EncodeWriteRequest unexpected error: %v", err)
	}
	if len(req.Timeseries) != 2 {
		t.Fatalf("len(Timeseries) = %d, want 2", len(req.Timeseries))
	}

	compressed, err := MarshalAndCompress(req)
	if err != nil {
		t.Fatalf("MarshalAndCompress unexpected error: %v", err)
	}

	// Verify round-trip Snappy + Protobuf decoding.
	raw, err := snappy.Decode(nil, compressed)
	if err != nil {
		t.Fatalf("snappy.Decode failed: %v", err)
	}
	var decoded prompb.WriteRequest
	if err := decoded.Unmarshal(raw); err != nil {
		t.Fatalf("WriteRequest.Unmarshal failed: %v", err)
	}

	if len(decoded.Timeseries) != 2 {
		t.Fatalf("decoded len(Timeseries) = %d, want 2", len(decoded.Timeseries))
	}

	// CPU series comes first lexicographically ("__name__=pulse_cpu..." < "__name__=pulse_network...").
	cpuSeries := decoded.Timeseries[0]
	if len(cpuSeries.Labels) != 2 {
		t.Fatalf("cpu labels = %+v, want 2 labels", cpuSeries.Labels)
	}
	if cpuSeries.Labels[0].Name != "__name__" || cpuSeries.Labels[1].Name != "host" {
		t.Errorf("labels not sorted lexicographically: %+v", cpuSeries.Labels)
	}
	if len(cpuSeries.Samples) != 2 {
		t.Fatalf("cpu len(Samples) = %d, want 2", len(cpuSeries.Samples))
	}
	if cpuSeries.Samples[0].Timestamp != t1.UnixMilli() || cpuSeries.Samples[0].Value != 15.0 {
		t.Errorf("expected oldest sample first, got %+v", cpuSeries.Samples[0])
	}
	if cpuSeries.Samples[1].Timestamp != t2.UnixMilli() || cpuSeries.Samples[1].Value != 30.5 {
		t.Errorf("expected newest sample second, got %+v", cpuSeries.Samples[1])
	}

	netSeries := decoded.Timeseries[1]
	if len(netSeries.Labels) != 3 {
		t.Fatalf("net labels = %+v, want 3 labels", netSeries.Labels)
	}
	if netSeries.Labels[0].Name != "__name__" || netSeries.Labels[1].Name != "host" || netSeries.Labels[2].Name != "interface" {
		t.Errorf("net labels not sorted lexicographically: %+v", netSeries.Labels)
	}
}

func TestEncodeWriteRequestErrors(t *testing.T) {
	now := time.Now().UTC()

	if _, err := EncodeWriteRequest([]collector.Sample{{Name: "", Value: 1, Timestamp: now}}); err == nil {
		t.Fatal("expected error for empty metric name")
	}
	if _, err := EncodeWriteRequest([]collector.Sample{{Name: "test_metric", Value: math.NaN(), Timestamp: now}}); err == nil {
		t.Fatal("expected error for NaN sample value")
	}
	if _, err := EncodeWriteRequest([]collector.Sample{{Name: "test_metric", Value: math.Inf(1), Timestamp: now}}); err == nil {
		t.Fatal("expected error for +Inf sample value")
	}
	if _, err := MarshalAndCompress(nil); err == nil {
		t.Fatal("expected error for nil WriteRequest")
	}

	emptyReq, err := EncodeWriteRequest(nil)
	if err != nil {
		t.Fatalf("EncodeWriteRequest(nil) unexpected error: %v", err)
	}
	if len(emptyReq.Timeseries) != 0 || len(emptyReq.Metadata) != 0 {
		t.Errorf("expected empty WriteRequest, got %+v", emptyReq)
	}

	unknownReq, err := EncodeWriteRequest([]collector.Sample{{
		Name:      "custom_unknown",
		Type:      collector.MetricType("other"),
		Value:     1,
		Timestamp: now,
		Labels:    map[string]string{"__name__": "ignored", "empty": ""},
	}})
	if err != nil {
		t.Fatalf("EncodeWriteRequest unknown type: %v", err)
	}
	if len(unknownReq.Metadata) != 1 || unknownReq.Metadata[0].Type != prompb.MetricMetadata_UNKNOWN {
		t.Errorf("expected UNKNOWN metadata type, got %+v", unknownReq.Metadata)
	}
	if len(unknownReq.Timeseries) != 1 || len(unknownReq.Timeseries[0].Labels) != 1 {
		t.Errorf("expected only __name__ label after filtering reserved/empty labels, got %+v", unknownReq.Timeseries)
	}
}
