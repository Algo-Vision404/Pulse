package spool

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/telemetry"
)

func makeSamples(seq int, count int) []collector.Sample {
	ts := time.Unix(1700000000+int64(seq*10), 0).UTC()
	out := make([]collector.Sample, 0, count)
	for i := 0; i < count; i++ {
		out = append(out, collector.NewSample(
			collector.MetricCPUUtilizationPercent,
			collector.MetricGauge,
			float64(seq*100+i),
			ts,
			"host-1",
			map[string]string{"seq": string(rune('a' + (seq % 26)))},
		))
	}
	return out
}

func TestSpoolFIFOOrderingRestartAndAckDeletion(t *testing.T) {
	dir := t.TempDir()
	metrics := telemetry.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	sp, err := Open(Options{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		SegmentMaxBytes: 250, // Force rotation across small batches
		DisableSync:     true,
		Metrics:         metrics,
		Logger:          logger,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	for i := 1; i <= 5; i++ {
		if err := sp.Append(makeSamples(i, 2)); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}

	if got := testutil.ToFloat64(metrics.SamplesPersisted); got != 10 {
		t.Errorf("SamplesPersisted = %v, want 10", got)
	}

	// Read batch 1 WITHOUT acking, then close and reopen to verify unacked replay.
	ctx := context.Background()
	b1, err := sp.ReadNext(ctx)
	if err != nil {
		t.Fatalf("ReadNext(1): %v", err)
	}
	if b1.Samples[0].Value != 100 {
		t.Fatalf("first sample value = %v, want 100", b1.Samples[0].Value)
	}
	if err := sp.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	sp, err = Open(Options{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		SegmentMaxBytes: 250,
		DisableSync:     true,
		Metrics:         metrics,
		Logger:          logger,
	})
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}

	// Batch 1 must still be first because it was never acked.
	b1Replay, err := sp.ReadNext(ctx)
	if err != nil {
		t.Fatalf("ReadNext(1 replay): %v", err)
	}
	if b1Replay.Samples[0].Value != 100 {
		t.Fatalf("replayed value = %v, want 100", b1Replay.Samples[0].Value)
	}
	if err := sp.Ack(b1Replay); err != nil {
		t.Fatalf("Ack(1): %v", err)
	}

	// Ack batch 2, then restart again to verify ack cursor persists across restarts.
	b2, err := sp.ReadNext(ctx)
	if err != nil {
		t.Fatalf("ReadNext(2): %v", err)
	}
	if b2.Samples[0].Value != 200 {
		t.Fatalf("second value = %v, want 200", b2.Samples[0].Value)
	}
	if err := sp.Ack(b2); err != nil {
		t.Fatalf("Ack(2): %v", err)
	}
	_ = sp.Close()

	sp, err = Open(Options{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		SegmentMaxBytes: 250,
		DisableSync:     true,
		Metrics:         metrics,
		Logger:          logger,
	})
	if err != nil {
		t.Fatalf("reopen 2 Open: %v", err)
	}
	defer sp.Close()

	for i := 3; i <= 5; i++ {
		b, err := sp.ReadNext(ctx)
		if err != nil {
			t.Fatalf("ReadNext(%d): %v", i, err)
		}
		wantVal := float64(i * 100)
		if b.Samples[0].Value != wantVal {
			t.Errorf("batch %d value = %v, want %v", i, b.Samples[0].Value, wantVal)
		}
		if err := sp.Ack(b); err != nil {
			t.Fatalf("Ack(%d): %v", i, err)
		}
	}

	// Only the active segment should remain after all sealed segments are acknowledged.
	entries, err := filepath.Glob(filepath.Join(dir, "seg-*.wal"))
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("remaining segment files = %d (%v), want 1 active segment", len(entries), entries)
	}
}

func TestSpoolRecoversFromInterruptedTailWrite(t *testing.T) {
	dir := t.TempDir()
	sp, err := Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := sp.Append(makeSamples(1, 2)); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	if err := sp.Append(makeSamples(2, 2)); err != nil {
		t.Fatalf("Append(2): %v", err)
	}
	_ = sp.Close()

	// Simulate an interrupted partial write appended to the end of segment 1.
	segPath := filepath.Join(dir, "seg-0000000000000001.wal")
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatalf("open segment: %v", err)
	}
	if _, err := f.Write([]byte("PLS\x01\x00\x00\x00\x02partial-tail")); err != nil {
		t.Fatalf("write corrupt tail: %v", err)
	}
	_ = f.Close()

	sp, err = Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
	})
	if err != nil {
		t.Fatalf("reopen after partial tail: %v", err)
	}
	defer sp.Close()

	// Appending a new batch after tail recovery must succeed cleanly.
	if err := sp.Append(makeSamples(3, 2)); err != nil {
		t.Fatalf("Append(3) after recovery: %v", err)
	}

	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		b, err := sp.ReadNext(ctx)
		if err != nil {
			t.Fatalf("ReadNext(%d): %v", i, err)
		}
		if b.Samples[0].Value != float64(i*100) {
			t.Errorf("batch %d value = %v, want %v", i, b.Samples[0].Value, float64(i*100))
		}
		if err := sp.Ack(b); err != nil {
			t.Fatalf("Ack(%d): %v", i, err)
		}
	}
}

func TestSpoolSkipsCorruptMidSegmentRecordAndTracksDropped(t *testing.T) {
	dir := t.TempDir()
	metrics := telemetry.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	sp, err := Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
		Metrics:     metrics,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := sp.Append(makeSamples(1, 2)); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	offsetAfterFirst := sp.TotalBytes()

	if err := sp.Append(makeSamples(2, 3)); err != nil {
		t.Fatalf("Append(2): %v", err)
	}
	if err := sp.Append(makeSamples(3, 2)); err != nil {
		t.Fatalf("Append(3): %v", err)
	}
	_ = sp.Close()

	// Corrupt a payload byte inside the second record while keeping its header valid.
	segPath := filepath.Join(dir, "seg-0000000000000001.wal")
	data, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	corruptIdx := offsetAfterFirst + recordHeaderSize + 5
	data[corruptIdx] ^= 0xFF
	if err := os.WriteFile(segPath, data, 0o640); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	sp, err = Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
		Metrics:     metrics,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer sp.Close()

	ctx := context.Background()
	b1, err := sp.ReadNext(ctx)
	if err != nil || b1.Samples[0].Value != 100 {
		t.Fatalf("expected batch 1 intact, got %+v, err=%v", b1, err)
	}
	_ = sp.Ack(b1)

	// Record 2 is corrupted (3 samples) and should be skipped, returning record 3 directly.
	b3, err := sp.ReadNext(ctx)
	if err != nil {
		t.Fatalf("ReadNext after corrupt record: %v", err)
	}
	if b3.Samples[0].Value != 300 {
		t.Fatalf("expected batch 3 (300), got %v", b3.Samples[0].Value)
	}
	_ = sp.Ack(b3)

	if dropped := testutil.ToFloat64(metrics.SamplesDropped); dropped != 3 {
		t.Errorf("SamplesDropped = %v, want 3", dropped)
	}
}

func TestSpoolEnforcesMaxBytesByEvictingOldest(t *testing.T) {
	dir := t.TempDir()
	metrics := telemetry.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	sp, err := Open(Options{
		Dir:             dir,
		MaxBytes:        600,
		SegmentMaxBytes: 150,
		DisableSync:     true,
		Metrics:         metrics,
		Logger:          logger,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sp.Close()

	// Each 2-sample batch is ~120 bytes; 10 batches (~1200 bytes) must evict oldest segments.
	for i := 1; i <= 10; i++ {
		if err := sp.Append(makeSamples(i, 2)); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
		if sp.TotalBytes() > 600 {
			t.Fatalf("spool TotalBytes = %d exceeded limit 600", sp.TotalBytes())
		}
	}

	if dropped := testutil.ToFloat64(metrics.SamplesDropped); dropped == 0 {
		t.Fatal("expected SamplesDropped > 0 after hitting MaxBytes limit")
	}

	// Oldest surviving batch must be strictly newer than batch 1, and latest batch (10) must be present.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	var values []float64
	for {
		b, err := sp.ReadNext(ctx)
		if errors.Is(err, context.DeadlineExceeded) {
			break
		}
		if err != nil {
			t.Fatalf("ReadNext: %v", err)
		}
		values = append(values, b.Samples[0].Value)
		_ = sp.Ack(b)
	}

	if len(values) == 0 {
		t.Fatal("expected surviving batches in spool")
	}
	if values[0] <= 100 {
		t.Errorf("expected oldest batch 100 to be evicted, got first=%v", values[0])
	}
	if values[len(values)-1] != 1000 {
		t.Errorf("expected newest batch 1000 to be preserved, got last=%v", values[len(values)-1])
	}
}

func TestSpoolCorruptAckStateFallsBackToReplay(t *testing.T) {
	dir := t.TempDir()
	sp, err := Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := sp.Append(makeSamples(1, 1)); err != nil {
		t.Fatalf("Append: %v", err)
	}
	b1, err := sp.ReadNext(context.Background())
	if err != nil {
		t.Fatalf("ReadNext: %v", err)
	}
	_ = sp.Ack(b1)
	_ = sp.Close()

	// Corrupt ack.state on disk.
	if err := os.WriteFile(filepath.Join(dir, ackFileName), []byte("corrupt-ack-state"), 0o640); err != nil {
		t.Fatalf("corrupt ack.state: %v", err)
	}

	sp, err = Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer sp.Close()

	// Safe at-least-once fallback replays from oldest surviving segment.
	replayed, err := sp.ReadNext(context.Background())
	if err != nil {
		t.Fatalf("ReadNext after corrupt ack.state: %v", err)
	}
	if replayed.Samples[0].Value != 100 {
		t.Errorf("replayed value = %v, want 100", replayed.Samples[0].Value)
	}
}

func TestSpoolConcurrentProducerConsumer(t *testing.T) {
	dir := t.TempDir()
	sp, err := Open(Options{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		SegmentMaxBytes: 512,
		DisableSync:     true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sp.Close()

	const totalBatches = 40
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= totalBatches; i++ {
			if err := sp.Append(makeSamples(i, 2)); err != nil {
				t.Errorf("Append(%d): %v", i, err)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	for i := 1; i <= totalBatches; i++ {
		b, err := sp.ReadNext(ctx)
		if err != nil {
			t.Fatalf("ReadNext(%d): %v", i, err)
		}
		if b.Samples[0].Value != float64(i*100) {
			t.Fatalf("out of order batch at %d: got %v, want %v", i, b.Samples[0].Value, float64(i*100))
		}
		if err := sp.Ack(b); err != nil {
			t.Fatalf("Ack(%d): %v", i, err)
		}
	}

	wg.Wait()
}

func TestSpoolSkipsCorruptMidSegmentHeaderAndRecoversSubsequentBatch(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	sp, err := Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := sp.Append(makeSamples(1, 2)); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	offsetAfterFirst := sp.TotalBytes()

	if err := sp.Append(makeSamples(2, 2)); err != nil {
		t.Fatalf("Append(2): %v", err)
	}
	if err := sp.Append(makeSamples(3, 2)); err != nil {
		t.Fatalf("Append(3): %v", err)
	}
	_ = sp.Close()

	// Corrupt the header of record 2 so header parsing fails and recovery must resynchronize at record 3.
	segPath := filepath.Join(dir, "seg-0000000000000001.wal")
	data, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data[offsetAfterFirst+5] ^= 0xFF
	if err := os.WriteFile(segPath, data, 0o640); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	sp, err = Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: true,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer sp.Close()

	ctx := context.Background()
	b1, err := sp.ReadNext(ctx)
	if err != nil || b1.Samples[0].Value != 100 {
		t.Fatalf("expected batch 1 intact, got %+v, err=%v", b1, err)
	}
	_ = sp.Ack(b1)

	b3, err := sp.ReadNext(ctx)
	if err != nil {
		t.Fatalf("ReadNext after corrupt header: %v", err)
	}
	if b3.Samples[0].Value != 300 {
		t.Fatalf("expected batch 3 (300) recovered, got %v", b3.Samples[0].Value)
	}
	_ = sp.Ack(b3)
}

func TestSpoolClosedAndBatchTooLargeErrors(t *testing.T) {
	metrics := telemetry.NewMetrics()
	sp, err := Open(Options{
		Dir:         t.TempDir(),
		MaxBytes:    128,
		DisableSync: true,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	err = sp.Append(makeSamples(1, 5))
	if !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("expected ErrBatchTooLarge, got %v", err)
	}
	if dropped := testutil.ToFloat64(metrics.SamplesDropped); dropped != 5 {
		t.Errorf("SamplesDropped = %v, want 5", dropped)
	}

	if err := sp.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent second Close.
	if err := sp.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	if err := sp.Append(makeSamples(2, 1)); !errors.Is(err, ErrSpoolClosed) {
		t.Errorf("Append after Close = %v, want ErrSpoolClosed", err)
	}
	if _, err := sp.ReadNext(context.Background()); !errors.Is(err, ErrSpoolClosed) {
		t.Errorf("ReadNext after Close = %v, want ErrSpoolClosed", err)
	}
	if err := sp.Ack(Batch{SegmentID: 1, NextOffset: 10}); !errors.Is(err, ErrSpoolClosed) {
		t.Errorf("Ack after Close = %v, want ErrSpoolClosed", err)
	}
}
