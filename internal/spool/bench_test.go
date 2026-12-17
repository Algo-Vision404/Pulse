package spool

import (
	"context"
	"testing"
)

func BenchmarkSpoolAppendNoSync(b *testing.B) {
	sp, err := Open(Options{
		Dir:             b.TempDir(),
		MaxBytes:        256 * 1024 * 1024,
		SegmentMaxBytes: 16 * 1024 * 1024,
		DisableSync:     true,
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer sp.Close()

	batch := makeSamples(1, 25)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sp.Append(batch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSpoolAppendReadAckCycle(b *testing.B) {
	sp, err := Open(Options{
		Dir:             b.TempDir(),
		MaxBytes:        256 * 1024 * 1024,
		SegmentMaxBytes: 16 * 1024 * 1024,
		DisableSync:     true,
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer sp.Close()

	batch := makeSamples(1, 25)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sp.Append(batch); err != nil {
			b.Fatal(err)
		}
		readBatch, err := sp.ReadNext(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if err := sp.Ack(readBatch); err != nil {
			b.Fatal(err)
		}
	}
}
