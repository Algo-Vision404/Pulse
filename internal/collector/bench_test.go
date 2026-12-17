package collector

import (
	"context"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/net"
)

func BenchmarkMemoryCollector(b *testing.B) {
	c := NewMemoryCollectorWithFunc("bench-host", func(context.Context) (*mem.VirtualMemoryStat, error) {
		return &mem.VirtualMemoryStat{
			Total:       16_000_000_000,
			Used:        8_000_000_000,
			Available:   8_000_000_000,
			UsedPercent: 50.0,
		}, nil
	})
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Collect(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCollectAllMocked(b *testing.B) {
	collectors := []Collector{
		NewCPUCollectorWithFunc("bench-host", time.Millisecond, func(context.Context, time.Duration, bool) ([]float64, error) {
			return []float64{22.5}, nil
		}),
		NewMemoryCollectorWithFunc("bench-host", func(context.Context) (*mem.VirtualMemoryStat, error) {
			return &mem.VirtualMemoryStat{Total: 16e9, Used: 8e9, Available: 8e9, UsedPercent: 50}, nil
		}),
		NewDiskCollectorWithFuncs(
			"bench-host",
			func(context.Context, bool) ([]disk.PartitionStat, error) {
				return []disk.PartitionStat{{Device: "/dev/sda1", Mountpoint: "/", Fstype: "ext4"}}, nil
			},
			func(context.Context, string) (*disk.UsageStat, error) {
				return &disk.UsageStat{Total: 100e9, Used: 40e9, Free: 60e9, UsedPercent: 40}, nil
			},
			nil,
		),
		NewNetworkCollectorWithFunc("bench-host", func(context.Context, bool) ([]net.IOCountersStat, error) {
			return []net.IOCountersStat{
				{Name: "eth0", BytesRecv: 1000, BytesSent: 2000},
				{Name: "lo", BytesRecv: 500, BytesSent: 500},
			}, nil
		}),
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		samples, failures := CollectAll(ctx, collectors, nil)
		if len(failures) > 0 || len(samples) == 0 {
			b.Fatalf("unexpected result: samples=%d failures=%d", len(samples), len(failures))
		}
	}
}
