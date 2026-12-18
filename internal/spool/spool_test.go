package spool

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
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
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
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
		Logger:      logger,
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

type failingWriter struct {
	n   int
	err error
}

func (w failingWriter) Write([]byte) (int, error) {
	return w.n, w.err
}

func TestSpoolCodecErrorsAndHeaderValidation(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()

	// Unknown and counter metric types round-trip cleanly.
	raw, err := encodeSamples([]collector.Sample{
		{
			Name:      "custom_metric",
			Type:      collector.MetricType("summary"),
			Value:     42.5,
			Timestamp: now,
			Labels:    map[string]string{"host": "h1"},
		},
		{
			Name:      "custom_counter",
			Type:      collector.MetricCounter,
			Value:     99,
			Timestamp: now,
		},
	})
	if err != nil {
		t.Fatalf("encodeSamples unknown/counter types: %v", err)
	}
	decoded, err := decodeSamples(raw)
	if err != nil {
		t.Fatalf("decodeSamples unknown/counter types: %v", err)
	}
	if len(decoded) != 2 || decoded[0].Type != "" || decoded[0].Value != 42.5 || decoded[1].Type != collector.MetricCounter {
		t.Fatalf("unexpected decoded samples: %+v", decoded)
	}

	// encodeSamples bounds errors.
	if _, err := encodeSamples([]collector.Sample{{Name: "", Timestamp: now}}); err == nil {
		t.Fatal("expected error for empty metric name")
	}
	if _, err := encodeSamples([]collector.Sample{{Name: strings.Repeat("a", 65536), Timestamp: now}}); err == nil {
		t.Fatal("expected error for oversized metric name")
	}
	if _, err := encodeSamples([]collector.Sample{{
		Name:      "m",
		Timestamp: now,
		Labels:    map[string]string{strings.Repeat("k", 65536): "v"},
	}}); err == nil {
		t.Fatal("expected error for oversized label key")
	}
	if _, err := encodeSamples([]collector.Sample{{
		Name:      "m",
		Timestamp: now,
		Labels:    map[string]string{"k": strings.Repeat("v", 65536)},
	}}); err == nil {
		t.Fatal("expected error for oversized label value")
	}

	// decodeSamples error paths.
	if _, err := decodeSamples([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error for short payload")
	}
	if _, err := decodeSamples(append(raw, 0x99)); err == nil {
		t.Fatal("expected error for trailing bytes")
	}
	// Truncate at every byte offset to exercise name, body, label key, and label value EOF checks.
	for cut := 4; cut < len(raw); cut++ {
		if _, err := decodeSamples(raw[:cut]); err == nil {
			t.Fatalf("expected error for truncated payload at %d bytes", cut)
		}
	}

	// parseRecordHeader error paths.
	if _, err := parseRecordHeader([]byte("short")); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("short header = %v, want io.ErrUnexpectedEOF", err)
	}
	badMagic := make([]byte, recordHeaderSize)
	copy(badMagic, "BAD!")
	if _, err := parseRecordHeader(badMagic); err == nil {
		t.Fatal("expected error for bad magic")
	}
	zeroLenFrame := buildRecordFrame(1, nil)
	if _, err := parseRecordHeader(zeroLenFrame[:recordHeaderSize]); err == nil {
		t.Fatal("expected error for zero payload length")
	}
	oversizedHdr := buildRecordFrame(1, []byte{1})
	binary.BigEndian.PutUint32(oversizedHdr[8:12], maxBatchPayload+1)
	if _, err := parseRecordHeader(oversizedHdr[:recordHeaderSize]); err == nil {
		t.Fatal("expected error for header CRC mismatch after mutating payloadLen")
	}
}

func TestSpoolRecoveryEdgeCasesAndHelpers(t *testing.T) {
	// Open validation errors.
	if _, err := Open(Options{Dir: "   "}); err == nil {
		t.Fatal("expected error for empty spool dir")
	}
	fileAsDir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(fileAsDir, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := Open(Options{Dir: fileAsDir}); err == nil {
		t.Fatal("expected error when spool dir is a regular file")
	}

	// parseSegmentFilename and writeAll edge cases.
	for _, bad := range []string{"other.wal", "seg-.wal", "seg-0000000000000000.wal", "seg-xyz.wal", "seg-1.tmp"} {
		if _, ok := parseSegmentFilename(bad); ok {
			t.Errorf("expected parseSegmentFilename(%q) to fail", bad)
		}
	}
	if err := writeAll(failingWriter{n: 0, err: nil}, []byte("abc")); !errors.Is(err, io.ErrShortWrite) {
		t.Errorf("writeAll(0, nil) = %v, want io.ErrShortWrite", err)
	}
	writeBoom := errors.New("disk full")
	if err := writeAll(failingWriter{n: 0, err: writeBoom}, []byte("abc")); !errors.Is(err, writeBoom) {
		t.Errorf("writeAll error = %v, want %v", err, writeBoom)
	}

	// Test with DisableSync: false (real sync path), non-segment dir entries, and corrupt payload decoding.
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "ignored-subdir"), 0o750); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("ignore"), 0o640); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	metrics := telemetry.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sp, err := Open(Options{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		SegmentMaxBytes: 1024,
		DisableSync:     false,
		Metrics:         metrics,
		Logger:          logger,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Empty batch is a no-op; invalid sample fails encoding.
	if err := sp.Append(nil); err != nil {
		t.Fatalf("Append(nil) = %v", err)
	}
	if err := sp.Append([]collector.Sample{{Name: ""}}); err == nil {
		t.Fatal("expected error for sample with empty name")
	}

	if err := sp.Append(makeSamples(1, 2)); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	b1, err := sp.ReadNext(context.Background())
	if err != nil {
		t.Fatalf("ReadNext(1): %v", err)
	}
	if err := sp.Ack(b1); err != nil {
		t.Fatalf("Ack(1): %v", err)
	}
	// Duplicate/stale ack is a no-op.
	if err := sp.Ack(b1); err != nil {
		t.Fatalf("stale Ack(1): %v", err)
	}
	if err := sp.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Append a frame whose payload CRC is valid, but whose payload fails decodeSamples,
	// followed by a partial payload at the tail to exercise partial-payload tail truncation.
	segPath := filepath.Join(dir, "seg-0000000000000001.wal")
	corruptPayloadFrame := buildRecordFrame(2, []byte{0, 0, 0, 1, 0, 5, 'a'})
	validTailFrame := buildRecordFrame(1, func() []byte {
		b, _ := encodeSamples(makeSamples(2, 1))
		return b
	}())
	partialPayloadFrame := validTailFrame[:recordHeaderSize+4]

	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.Write(corruptPayloadFrame); err != nil {
		t.Fatalf("write corrupt payload frame: %v", err)
	}
	if _, err := f.Write(validTailFrame); err != nil {
		t.Fatalf("write valid tail frame: %v", err)
	}
	if _, err := f.Write(partialPayloadFrame); err != nil {
		t.Fatalf("write partial payload frame: %v", err)
	}
	_ = f.Close()

	sp, err = Open(Options{
		Dir:         dir,
		MaxBytes:    1024 * 1024,
		DisableSync: false,
		Metrics:     metrics,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("reopen after partial payload: %v", err)
	}

	b2, err := sp.ReadNext(context.Background())
	if err != nil {
		t.Fatalf("ReadNext(2): %v", err)
	}
	if b2.Samples[0].Value != 200 {
		t.Fatalf("expected batch 2 (200), got %v", b2.Samples[0].Value)
	}
	if dropped := testutil.ToFloat64(metrics.SamplesDropped); dropped != 2 {
		t.Errorf("SamplesDropped = %v, want 2", dropped)
	}
	_ = sp.Ack(b2)

	// Pre-canceled context returns immediately.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sp.ReadNext(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Errorf("ReadNext(canceled) = %v, want context.Canceled", err)
	}

	// Blocked ReadNext wakes up with ErrSpoolClosed on Close().
	readErrCh := make(chan error, 1)
	go func() {
		_, err := sp.ReadNext(context.Background())
		readErrCh <- err
	}()
	time.Sleep(20 * time.Millisecond)
	if err := sp.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := <-readErrCh; !errors.Is(err, ErrSpoolClosed) {
		t.Errorf("blocked ReadNext after Close = %v, want ErrSpoolClosed", err)
	}
}

func TestSpoolAckStateRecoveryVariants(t *testing.T) {
	// Variant 1: ack.state has valid magic/length but bad CRC -> fallback replay.
	dir1 := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sp, err := Open(Options{Dir: dir1, MaxBytes: 1024 * 1024, DisableSync: true, Logger: logger})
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

	ackPath := filepath.Join(dir1, ackFileName)
	ackBytes, err := os.ReadFile(ackPath)
	if err != nil {
		t.Fatalf("ReadFile ack.state: %v", err)
	}
	ackBytes[len(ackBytes)-1] ^= 0xFF
	if err := os.WriteFile(ackPath, ackBytes, 0o640); err != nil {
		t.Fatalf("WriteFile ack.state: %v", err)
	}

	sp, err = Open(Options{Dir: dir1, MaxBytes: 1024 * 1024, DisableSync: true, Logger: logger})
	if err != nil {
		t.Fatalf("reopen bad ack CRC: %v", err)
	}
	replayed, err := sp.ReadNext(context.Background())
	if err != nil || replayed.Samples[0].Value != 100 {
		t.Fatalf("expected replay of batch 1, got %+v, err=%v", replayed, err)
	}
	_ = sp.Close()

	// Variant 2: ackSegID > lastSeg.id (recreates next segment cleanly).
	dir2 := t.TempDir()
	sp2, err := Open(Options{Dir: dir2, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("Open dir2: %v", err)
	}
	if err := sp2.Append(makeSamples(1, 1)); err != nil {
		t.Fatalf("Append dir2: %v", err)
	}
	_ = sp2.Close()

	// Write ack.state pointing to segment 5 while only segment 1 exists on disk.
	spTmp := &DiskSpool{dir: dir2, readSegID: 5, readOffset: 0, disableSync: true}
	if err := spTmp.saveAckStateLocked(); err != nil {
		t.Fatalf("saveAckStateLocked: %v", err)
	}

	sp2, err = Open(Options{Dir: dir2, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("reopen ackSegID > lastSeg.id: %v", err)
	}
	_ = sp2.Close()

	if _, err := os.Stat(filepath.Join(dir2, "seg-0000000000000005.wal")); err != nil {
		t.Errorf("expected recreated segment 5: %v", err)
	}

	// Variant 3: ackOffset out of bounds (> seg.size) resets readOffset to 0.
	dir3 := t.TempDir()
	sp3, err := Open(Options{Dir: dir3, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("Open dir3: %v", err)
	}
	if err := sp3.Append(makeSamples(1, 1)); err != nil {
		t.Fatalf("Append dir3: %v", err)
	}
	_ = sp3.Close()

	spTmp3 := &DiskSpool{dir: dir3, readSegID: 1, readOffset: 999999, disableSync: true}
	if err := spTmp3.saveAckStateLocked(); err != nil {
		t.Fatalf("saveAckStateLocked dir3: %v", err)
	}
	sp3, err = Open(Options{Dir: dir3, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("reopen out-of-bounds offset: %v", err)
	}
	defer sp3.Close()

	b3, err := sp3.ReadNext(context.Background())
	if err != nil || b3.Samples[0].Value != 100 {
		t.Fatalf("expected batch 1 replay on out-of-bounds ackOffset, got %+v, err=%v", b3, err)
	}

	// Variant 4: empty segment dir with existing ack.state resumes at ackSegID.
	dir4 := t.TempDir()
	spTmp4 := &DiskSpool{dir: dir4, readSegID: 7, readOffset: 0, disableSync: true}
	if err := spTmp4.saveAckStateLocked(); err != nil {
		t.Fatalf("saveAckStateLocked dir4: %v", err)
	}
	sp4, err := Open(Options{Dir: dir4, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("Open dir4: %v", err)
	}
	defer sp4.Close()
	if _, err := os.Stat(filepath.Join(dir4, "seg-0000000000000007.wal")); err != nil {
		t.Errorf("expected initial segment 7 from ack.state: %v", err)
	}

	// Variant 5: resync header scan across >4096 bytes of mid-segment corruption.
	dir5 := t.TempDir()
	sp5, err := Open(Options{Dir: dir5, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("Open dir5: %v", err)
	}
	_ = sp5.Close()

	seg5 := filepath.Join(dir5, "seg-0000000000000001.wal")
	garbage := make([]byte, 5000)
	copy(garbage[100:], "PLS\x01badheader") // false magic candidate to force scan past 4096-byte chunk
	validPayload, _ := encodeSamples(makeSamples(9, 1))
	validFrame := buildRecordFrame(1, validPayload)
	if err := os.WriteFile(seg5, append(garbage, validFrame...), 0o640); err != nil {
		t.Fatalf("WriteFile seg5: %v", err)
	}

	sp5, err = Open(Options{Dir: dir5, MaxBytes: 1024 * 1024, DisableSync: true, Logger: logger})
	if err != nil {
		t.Fatalf("reopen dir5: %v", err)
	}
	defer sp5.Close()

	b5, err := sp5.ReadNext(context.Background())
	if err != nil || b5.Samples[0].Value != 900 {
		t.Fatalf("expected batch 9 (900) after multi-chunk resync, got %+v, err=%v", b5, err)
	}

	// Variant 6: recover drops front segment already behind ack.state, and handles ackSegID < segs[0].id.
	dir6 := t.TempDir()
	sp6, err := Open(Options{Dir: dir6, MaxBytes: 1024 * 1024, SegmentMaxBytes: 100, DisableSync: true})
	if err != nil {
		t.Fatalf("Open dir6: %v", err)
	}
	if err := sp6.Append(makeSamples(1, 2)); err != nil {
		t.Fatalf("Append(1) dir6: %v", err)
	}
	if err := sp6.Append(makeSamples(2, 2)); err != nil {
		t.Fatalf("Append(2) dir6: %v", err)
	}
	_ = sp6.Close()

	// Point ack.state to segment 2 while segment 1 still exists on disk.
	spTmp6 := &DiskSpool{dir: dir6, readSegID: 2, readOffset: 0, disableSync: true}
	if err := spTmp6.saveAckStateLocked(); err != nil {
		t.Fatalf("saveAckStateLocked dir6: %v", err)
	}
	sp6, err = Open(Options{Dir: dir6, MaxBytes: 1024 * 1024, SegmentMaxBytes: 100, DisableSync: true})
	if err != nil {
		t.Fatalf("reopen dir6: %v", err)
	}
	b6, err := sp6.ReadNext(context.Background())
	if err != nil || b6.Samples[0].Value != 200 {
		t.Fatalf("expected batch 2 (200) after dropping acked seg 1, got %+v, err=%v", b6, err)
	}
	_ = sp6.Close()

	// Variant 7: sole active segment rotates and evicts when maxBytes is reached with readOffset > 0,
	// and corrupt >=20-byte tail record (bad header) is truncated cleanly.
	dir7 := t.TempDir()
	metrics7 := telemetry.NewMetrics()
	sp7, err := Open(Options{Dir: dir7, MaxBytes: 220, SegmentMaxBytes: 1024, DisableSync: true, Metrics: metrics7, Logger: logger})
	if err != nil {
		t.Fatalf("Open dir7: %v", err)
	}
	if err := sp7.Append(makeSamples(1, 1)); err != nil {
		t.Fatalf("Append(1) dir7: %v", err)
	}
	if err := sp7.Append(makeSamples(2, 1)); err != nil {
		t.Fatalf("Append(2) dir7: %v", err)
	}
	b7a, err := sp7.ReadNext(context.Background())
	if err != nil {
		t.Fatalf("ReadNext dir7: %v", err)
	}
	_ = sp7.Ack(b7a)
	// Appending another batch exceeds 220 bytes on the sole active segment, forcing rotation + eviction.
	if err := sp7.Append(makeSamples(3, 1)); err != nil {
		t.Fatalf("Append(3) dir7: %v", err)
	}
	_ = sp7.Close()

	// Append 25 bytes of invalid header bytes to the active segment tail, then reopen to verify truncation.
	segs7, err := filepath.Glob(filepath.Join(dir7, "seg-*.wal"))
	if err != nil || len(segs7) == 0 {
		t.Fatalf("Glob dir7: %v (%v)", segs7, err)
	}
	f7, err := os.OpenFile(segs7[len(segs7)-1], os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatalf("OpenFile dir7: %v", err)
	}
	_, _ = f7.Write(make([]byte, 25))
	_ = f7.Close()

	sp7, err = Open(Options{Dir: dir7, MaxBytes: 220, SegmentMaxBytes: 1024, DisableSync: true, Metrics: metrics7, Logger: logger})
	if err != nil {
		t.Fatalf("reopen dir7: %v", err)
	}
	defer sp7.Close()

	// Variant 8: stale ackSegID < segs[0].id falls back to segs[0].
	dir8 := t.TempDir()
	sp8, err := Open(Options{Dir: dir8, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("Open dir8: %v", err)
	}
	if err := sp8.Append(makeSamples(1, 1)); err != nil {
		t.Fatalf("Append dir8: %v", err)
	}
	_ = sp8.Close()
	if err := os.Rename(filepath.Join(dir8, "seg-0000000000000001.wal"), filepath.Join(dir8, "seg-0000000000000003.wal")); err != nil {
		t.Fatalf("Rename seg dir8: %v", err)
	}
	spTmp8 := &DiskSpool{dir: dir8, readSegID: 1, readOffset: 50, disableSync: true}
	if err := spTmp8.saveAckStateLocked(); err != nil {
		t.Fatalf("saveAckStateLocked dir8: %v", err)
	}
	sp8, err = Open(Options{Dir: dir8, MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("reopen dir8: %v", err)
	}
	defer sp8.Close()
	b8, err := sp8.ReadNext(context.Background())
	if err != nil || b8.Samples[0].Value != 100 {
		t.Fatalf("expected replay from seg 3, got %+v, err=%v", b8, err)
	}
}

func TestSpoolReadNextAndReadRecordGuards(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sp, err := Open(Options{Dir: dir, MaxBytes: 1024 * 1024, SegmentMaxBytes: 100, DisableSync: true, Logger: logger})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sp.Close()

	if err := sp.Append(makeSamples(1, 2)); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	if err := sp.Append(makeSamples(2, 2)); err != nil {
		t.Fatalf("Append(2): %v", err)
	}

	// Simulate readSegID pointing to an unknown segment and verify fallback to segments[0].
	sp.mu.Lock()
	sp.readSegID = 999
	sp.readOffset = 0
	b, hasData, err := sp.readNextLocked()
	sp.mu.Unlock()
	if err != nil || !hasData || b.Samples[0].Value != 100 {
		t.Fatalf("readNextLocked fallback = (%+v, %v, %v), want batch 100", b, hasData, err)
	}

	// Simulate sealed segment[0] already fully read (readOffset >= seg.size) -> auto-drop front segment.
	sp.mu.Lock()
	sp.readSegID = sp.segments[0].id
	sp.readOffset = sp.segments[0].size
	b2, hasData2, err := sp.readNextLocked()
	sp.mu.Unlock()
	if err != nil || !hasData2 || b2.Samples[0].Value != 200 {
		t.Fatalf("readNextLocked sealed drop = (%+v, %v, %v), want batch 200", b2, hasData2, err)
	}

	// Exercise readRecordFromFile boundary guards against truncated/oversized seg.size metadata.
	f, err := os.Open(sp.segments[0].path)
	if err != nil {
		t.Fatalf("Open segment: %v", err)
	}
	sp.mu.Lock()
	sp.readOffset = 10
	_, adv1, ok1, err1 := sp.readRecordFromFile(f, segmentMeta{id: sp.segments[0].id, path: sp.segments[0].path, size: 15})
	sp.readOffset = 0
	_, adv2, ok2, err2 := sp.readRecordFromFile(f, segmentMeta{id: sp.segments[0].id, path: sp.segments[0].path, size: recordHeaderSize + 1})
	sp.mu.Unlock()
	_ = f.Close()
	if err1 != nil || !adv1 || ok1 {
		t.Errorf("short-header guard = (%v, %v, %v), want (true, false, nil)", adv1, ok1, err1)
	}
	if err2 != nil || !adv2 || ok2 {
		t.Errorf("oversized-payload guard = (%v, %v, %v), want (true, false, nil)", adv2, ok2, err2)
	}

	// Empty segments slice returns no data cleanly.
	sp.mu.Lock()
	savedSegs := sp.segments
	sp.segments = nil
	_, hasEmpty, errEmpty := sp.readNextLocked()
	sp.segments = savedSegs
	sp.mu.Unlock()
	if errEmpty != nil || hasEmpty {
		t.Errorf("empty segments readNextLocked = (%v, %v), want (false, nil)", hasEmpty, errEmpty)
	}

	// ReadNext returns an error if the target segment file disappears.
	sp.mu.Lock()
	sp.segments[0].path = filepath.Join(dir, "does-not-exist.wal")
	sp.mu.Unlock()
	if _, err := sp.ReadNext(context.Background()); err == nil {
		t.Error("expected ReadNext error when segment file is missing")
	}

	// countSamplesFromOffset handles startOffset >= size, missing files, and corrupt headers cleanly.
	if got := sp.countSamplesFromOffset(filepath.Join(dir, "missing.wal"), 0, 100); got != 0 {
		t.Errorf("countSamplesFromOffset(missing) = %d, want 0", got)
	}
	if got := sp.countSamplesFromOffset(filepath.Join(dir, "missing.wal"), 100, 100); got != 0 {
		t.Errorf("countSamplesFromOffset(start>=size) = %d, want 0", got)
	}
	badSeg := filepath.Join(dir, "corrupt-count.wal")
	if err := os.WriteFile(badSeg, make([]byte, recordHeaderSize+10), 0o640); err != nil {
		t.Fatalf("WriteFile badSeg: %v", err)
	}
	if got := sp.countSamplesFromOffset(badSeg, 0, recordHeaderSize+10); got != 0 {
		t.Errorf("countSamplesFromOffset(corrupt) = %d, want 0", got)
	}
	// Valid header whose payload extends past size breaks cleanly in countSamplesFromOffset.
	validHdrFrame := buildRecordFrame(2, []byte("0123456789"))
	if err := os.WriteFile(badSeg, validHdrFrame[:recordHeaderSize+3], 0o640); err != nil {
		t.Fatalf("WriteFile short payload badSeg: %v", err)
	}
	if got := sp.countSamplesFromOffset(badSeg, 0, recordHeaderSize+3); got != 0 {
		t.Errorf("countSamplesFromOffset(short payload) = %d, want 0", got)
	}

	// dropFrontSegmentAsAckedLocked is a no-op when <= 1 segment exists.
	sp.mu.Lock()
	sp.segments = sp.segments[:1]
	if err := sp.dropFrontSegmentAsAckedLocked(); err != nil {
		t.Errorf("dropFrontSegmentAsAckedLocked(1 seg) = %v, want nil", err)
	}
	sp.mu.Unlock()

	// Partial header (< recordHeaderSize) at segment tail is truncated during recovery.
	dirPartialHdr := t.TempDir()
	spPartial, err := Open(Options{Dir: dirPartialHdr, MaxBytes: 1024 * 1024, DisableSync: true, Logger: logger})
	if err != nil {
		t.Fatalf("Open dirPartialHdr: %v", err)
	}
	if err := spPartial.Append(makeSamples(1, 1)); err != nil {
		t.Fatalf("Append dirPartialHdr: %v", err)
	}
	validSize := spPartial.TotalBytes()
	_ = spPartial.Close()

	segPartial := filepath.Join(dirPartialHdr, "seg-0000000000000001.wal")
	fPartial, err := os.OpenFile(segPartial, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatalf("OpenFile segPartial: %v", err)
	}
	_, _ = fPartial.Write([]byte("PLS\x01abc")) // 7 bytes < recordHeaderSize
	_ = fPartial.Close()

	spPartial, err = Open(Options{Dir: dirPartialHdr, MaxBytes: 1024 * 1024, DisableSync: true, Logger: logger})
	if err != nil {
		t.Fatalf("reopen dirPartialHdr: %v", err)
	}
	if spPartial.TotalBytes() != validSize {
		t.Errorf("TotalBytes after partial header truncation = %d, want %d", spPartial.TotalBytes(), validSize)
	}
	_ = spPartial.Close()

	// readRecordFromFile with corrupt header and no subsequent valid header advances to seg.size.
	corruptNoNext := filepath.Join(dir, "corrupt-no-next.wal")
	if err := os.WriteFile(corruptNoNext, make([]byte, recordHeaderSize+5), 0o640); err != nil {
		t.Fatalf("WriteFile corruptNoNext: %v", err)
	}
	fBad, err := os.Open(corruptNoNext)
	if err != nil {
		t.Fatalf("Open corruptNoNext: %v", err)
	}
	sp.mu.Lock()
	sp.readOffset = 0
	_, advBad, okBad, errBad := sp.readRecordFromFile(fBad, segmentMeta{id: 1, path: corruptNoNext, size: recordHeaderSize + 5})
	sp.mu.Unlock()
	_ = fBad.Close()
	if errBad != nil || !advBad || okBad {
		t.Errorf("corrupt-no-next readRecordFromFile = (%v, %v, %v), want (true, false, nil)", advBad, okBad, errBad)
	}
}

func TestSpoolRotateWithSyncEnabled(t *testing.T) {
	dir := t.TempDir()
	sp, err := Open(Options{
		Dir:             dir,
		MaxBytes:        1024 * 1024,
		SegmentMaxBytes: 100,
		DisableSync:     false,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sp.Close()

	if err := sp.Append(makeSamples(1, 2)); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	if err := sp.Append(makeSamples(2, 2)); err != nil {
		t.Fatalf("Append(2): %v", err)
	}

	segs, err := filepath.Glob(filepath.Join(dir, "seg-*.wal"))
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(segs) != 2 {
		t.Errorf("segment count = %d, want 2 after sync-enabled rotation", len(segs))
	}
}
