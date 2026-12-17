package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/config"
	"github.com/kop/pulse/internal/sender"
	"github.com/kop/pulse/internal/spool"
	"github.com/kop/pulse/internal/telemetry"
)

// tsdbRecorder simulates Prometheus TSDB ingestion, tracking total samples received
// versus deduplicated unique (series, timestamp_ms) tuples, plus optional fault injection.
type tsdbRecorder struct {
	mu                 sync.Mutex
	mode               atomic.Int32 // 0 = healthy (204), 1 = 503 outage, 2 = 429 rate-limit, 3 = ingest-then-500 (duplicate trigger)
	totalReceived      int64
	duplicateCount     int64
	unique             map[string]float64
	timestampsByMetric map[string][]int64
}

func newTSDBRecorder() *tsdbRecorder {
	return &tsdbRecorder{
		unique:             make(map[string]float64),
		timestampsByMetric: make(map[string][]int64),
	}
}

func (r *tsdbRecorder) handler(w http.ResponseWriter, req *http.Request) {
	mode := r.mode.Load()
	if mode == 1 {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if mode == 2 {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}

	body, err := io.ReadAll(req.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	raw, err := snappy.Decode(nil, body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var writeReq prompb.WriteRequest
	if err := writeReq.Unmarshal(raw); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	for _, ts := range writeReq.Timeseries {
		seriesID := formatSeriesKey(ts.Labels)
		metricName := labelValue(ts.Labels, "__name__")
		for _, s := range ts.Samples {
			r.totalReceived++
			sampleKey := fmt.Sprintf("%s@%d", seriesID, s.Timestamp)
			if _, exists := r.unique[sampleKey]; exists {
				r.duplicateCount++
			} else {
				r.unique[sampleKey] = s.Value
				r.timestampsByMetric[metricName] = append(r.timestampsByMetric[metricName], s.Timestamp)
			}
		}
	}
	r.mu.Unlock()

	if mode == 3 {
		// Simulate ingestion succeeding on server before connection drops / returns 500 once,
		// triggering a client retry and duplicate delivery on recovery.
		r.mode.CompareAndSwap(3, 0)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (r *tsdbRecorder) uniqueCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.unique)
}

func (r *tsdbRecorder) stats() (total, unique, duplicates int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return int(r.totalReceived), len(r.unique), int(r.duplicateCount)
}

func (r *tsdbRecorder) hasMetric(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.timestampsByMetric[name]) > 0
}

func formatSeriesKey(labels []prompb.Label) string {
	var b strings.Builder
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(l.Name)
		b.WriteByte('=')
		b.WriteString(l.Value)
	}
	return b.String()
}

func labelValue(labels []prompb.Label, name string) string {
	for _, l := range labels {
		if l.Name == name {
			return l.Value
		}
	}
	return ""
}

type failingCollector struct{ name string }

func (f failingCollector) Name() string { return f.name }
func (f failingCollector) Collect(context.Context) ([]collector.Sample, error) {
	return nil, errors.New("simulated sensor failure")
}

func TestIntegrationAllCollectorsToPrometheus(t *testing.T) {
	rec := newTSDBRecorder()
	promSrv := httptest.NewServer(http.HandlerFunc(rec.handler))
	defer promSrv.Close()

	metrics := telemetry.NewMetrics()
	sp, err := spool.Open(spool.Options{
		Dir:         t.TempDir(),
		MaxBytes:    10 * 1024 * 1024,
		DisableSync: true,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatalf("spool.Open: %v", err)
	}
	defer sp.Close()

	rwSender, err := sender.NewRemoteWriteSender(sender.Options{
		Endpoint:       promSrv.URL,
		Timeout:        2 * time.Second,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		MaxAttempts:    3,
		Metrics:        metrics,
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	cfg := config.Config{
		HostID:              "int-host",
		CollectionInterval:  5 * time.Second,
		InternalListenAddr:  "127.0.0.1:0",
		RemoteWriteURL:      promSrv.URL,
		RetryInitialBackoff: 10 * time.Millisecond,
	}

	collectors := []collector.Collector{
		collector.NewCPUCollector("int-host", 50*time.Millisecond),
		collector.NewMemoryCollector("int-host"),
		collector.NewDiskCollector("int-host", nil),
		collector.NewNetworkCollector("int-host"),
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		errCh <- runAgent(ctx, cfg, collectors, sp, rwSender, metrics, logger)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if testutil.ToFloat64(metrics.SamplesSent) > 0 && testutil.ToFloat64(metrics.SamplesSent) == testutil.ToFloat64(metrics.SamplesPersisted) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runAgent: %v", err)
	}

	persisted := int(testutil.ToFloat64(metrics.SamplesPersisted))
	total, unique, dups := rec.stats()
	if unique == 0 || unique != persisted {
		t.Fatalf("unique ingested=%d, persisted=%d (total=%d, dups=%d)", unique, persisted, total, dups)
	}

	for _, metric := range []string{
		collector.MetricCPUUtilizationPercent,
		collector.MetricMemoryTotalBytes,
		collector.MetricDiskTotalBytes,
		collector.MetricNetworkReceiveBytesTotal,
	} {
		if !rec.hasMetric(metric) {
			t.Errorf("expected metric family %s to be ingested", metric)
		}
	}
}

func TestIntegrationCollectorFailureIsolation(t *testing.T) {
	rec := newTSDBRecorder()
	promSrv := httptest.NewServer(http.HandlerFunc(rec.handler))
	defer promSrv.Close()

	metrics := telemetry.NewMetrics()
	sp, err := spool.Open(spool.Options{
		Dir:         t.TempDir(),
		MaxBytes:    10 * 1024 * 1024,
		DisableSync: true,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatalf("spool.Open: %v", err)
	}
	defer sp.Close()

	rwSender, err := sender.NewRemoteWriteSender(sender.Options{
		Endpoint:       promSrv.URL,
		Timeout:        2 * time.Second,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		MaxAttempts:    2,
		Metrics:        metrics,
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	cfg := config.Config{
		HostID:              "int-host",
		CollectionInterval:  5 * time.Second,
		InternalListenAddr:  "127.0.0.1:0",
		RemoteWriteURL:      promSrv.URL,
		RetryInitialBackoff: 10 * time.Millisecond,
	}

	collectors := []collector.Collector{
		failingCollector{name: "broken-sensor"},
		collector.NewMemoryCollector("int-host"),
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		errCh <- runAgent(ctx, cfg, collectors, sp, rwSender, metrics, logger)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if rec.uniqueCount() >= 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runAgent: %v", err)
	}

	if got := testutil.ToFloat64(metrics.CollectorFailures.WithLabelValues("broken-sensor")); got < 1 {
		t.Errorf("CollectorFailures{broken-sensor} = %v, want >= 1", got)
	}
	if rec.uniqueCount() < 4 {
		t.Errorf("expected healthy memory samples to still be delivered, got %d", rec.uniqueCount())
	}
}

func TestIntegrationNetworkInterruptionOutageRestartAndReplay(t *testing.T) {
	rec := newTSDBRecorder()
	promSrv := httptest.NewServer(http.HandlerFunc(rec.handler))
	defer promSrv.Close()

	spoolDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	newAgentDeps := func(maxAttempts int) (*spool.DiskSpool, *sender.RemoteWriteSender, *telemetry.Metrics) {
		m := telemetry.NewMetrics()
		sp, openErr := spool.Open(spool.Options{
			Dir:             spoolDir,
			MaxBytes:        10 * 1024 * 1024,
			SegmentMaxBytes: 1024, // Exercise multi-segment rotation & deletion
			DisableSync:     true,
			Metrics:         m,
			Logger:          logger,
		})
		if openErr != nil {
			t.Fatalf("spool.Open: %v", openErr)
		}
		s, sendErr := sender.NewRemoteWriteSender(sender.Options{
			Endpoint:       promSrv.URL,
			Timeout:        500 * time.Millisecond,
			InitialBackoff: 10 * time.Millisecond,
			MaxBackoff:     30 * time.Millisecond,
			MaxAttempts:    maxAttempts,
			Metrics:        m,
			Logger:         logger,
		})
		if sendErr != nil {
			t.Fatalf("NewRemoteWriteSender: %v", sendErr)
		}
		return sp, s, m
	}

	cfg := config.Config{
		HostID:              "int-host",
		CollectionInterval:  60 * time.Millisecond,
		InternalListenAddr:  "127.0.0.1:0",
		RemoteWriteURL:      promSrv.URL,
		SpoolDir:            spoolDir,
		SpoolMaxBytes:       10 * 1024 * 1024,
		RetryInitialBackoff: 15 * time.Millisecond,
	}

	// Phase A: Healthy delivery baseline, then Prometheus outage (503) + 429 interruption.
	sp1, s1, m1 := newAgentDeps(1)
	ctx1, cancel1 := context.WithCancel(context.Background())
	errCh1 := make(chan error, 1)
	collectors := []collector.Collector{collector.NewMemoryCollector("int-host")}
	go func() {
		errCh1 <- runAgent(ctx1, cfg, collectors, sp1, s1, m1, logger)
	}()

	// Wait for baseline healthy ingestion (>= 4 samples).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && rec.uniqueCount() < 4 {
		time.Sleep(10 * time.Millisecond)
	}
	if rec.uniqueCount() < 4 {
		t.Fatalf("baseline ingestion failed: unique=%d", rec.uniqueCount())
	}

	// Simulate Prometheus outage (503) while Pulse keeps collecting & persisting.
	rec.mode.Store(1)
	preOutagePersisted := int(testutil.ToFloat64(m1.SamplesPersisted))
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && int(testutil.ToFloat64(m1.SamplesPersisted)) < preOutagePersisted+12 {
		time.Sleep(15 * time.Millisecond)
	}

	// Simulate agent restart mid-outage.
	cancel1()
	if err := <-errCh1; err != nil {
		t.Fatalf("runAgent(1): %v", err)
	}
	_ = sp1.Close()
	persistedRun1 := int(testutil.ToFloat64(m1.SamplesPersisted))

	// Phase B: Restart agent while Prometheus first returns 429 then recovers with an
	// ingest-then-500 duplicate fault before turning fully healthy (mode 0).
	rec.mode.Store(2) // 429 first
	sp2, s2, m2 := newAgentDeps(3)
	cfg.CollectionInterval = 80 * time.Millisecond
	ctx2, cancel2 := context.WithCancel(context.Background())
	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- runAgent(ctx2, cfg, collectors, sp2, s2, m2, logger)
	}()

	time.Sleep(100 * time.Millisecond)
	// Transition to mode 3: Prometheus accepts one batch then returns 500 once (provoking duplicate), then healthy (mode 0).
	rec.mode.Store(3)

	// Wait until spool drains completely (all persisted samples delivered).
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if sp2.TotalBytes() <= 512 && rec.uniqueCount() >= persistedRun1+int(testutil.ToFloat64(m2.SamplesPersisted)) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel2()
	if err := <-errCh2; err != nil {
		t.Fatalf("runAgent(2): %v", err)
	}
	_ = sp2.Close()

	totalPersisted := persistedRun1 + int(testutil.ToFloat64(m2.SamplesPersisted))
	totalReceived, uniqueIngested, dups := rec.stats()

	t.Logf("Outage/Restart/Replay Summary: persisted=%d unique_ingested=%d total_received=%d duplicates=%d",
		totalPersisted, uniqueIngested, totalReceived, dups)

	if uniqueIngested != totalPersisted {
		t.Errorf("data loss or mismatch: unique_ingested=%d != total_persisted=%d", uniqueIngested, totalPersisted)
	}
	if dups < 1 {
		t.Errorf("expected at least 1 idempotently handled duplicate from ingest-then-500 fault, got %d", dups)
	}
}
