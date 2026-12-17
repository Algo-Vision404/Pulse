package sender

import (
	"fmt"
	"testing"
	"time"

	"github.com/kop/pulse/internal/collector"
)

func buildBenchBatch(n int) []collector.Sample {
	now := time.Unix(1700000000, 0).UTC()
	out := make([]collector.Sample, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, collector.NewSample(
			fmt.Sprintf("pulse_bench_metric_%d", i%10),
			collector.MetricGauge,
			float64(i)*1.25,
			now,
			"bench-host",
			map[string]string{"interface": fmt.Sprintf("eth%d", i%4)},
		))
	}
	return out
}

func BenchmarkEncodeAndCompressWriteRequest(b *testing.B) {
	batch := buildBenchBatch(25)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req, err := EncodeWriteRequest(batch)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := MarshalAndCompress(req); err != nil {
			b.Fatal(err)
		}
	}
}
