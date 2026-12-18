package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

func newMockPromServer(t *testing.T, healthy *atomic.Bool, receivedSamples *atomic.Int64) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read remote write body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, err := snappy.Decode(nil, body)
		if err != nil {
			t.Errorf("snappy decode: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req prompb.WriteRequest
		if err := req.Unmarshal(raw); err != nil {
			t.Errorf("unmarshal write request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, ts := range req.Timeseries {
			receivedSamples.Add(int64(len(ts.Samples)))
		}
		w.WriteHeader(http.StatusNoContent)
	}))
}

func TestRunAgentEndToEndWithMockPrometheus(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	var receivedSamples atomic.Int64

	promSrv := newMockPromServer(t, &healthy, &receivedSamples)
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
		HostID:              "test-host",
		CollectionInterval:  5 * time.Second,
		InternalListenAddr:  "127.0.0.1:0",
		RemoteWriteURL:      promSrv.URL,
		RetryInitialBackoff: 10 * time.Millisecond,
	}

	collectors := []collector.Collector{
		collector.NewCPUCollector("test-host", 50*time.Millisecond),
		collector.NewMemoryCollector("test-host"),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		errCh <- runAgent(ctx, cfg, collectors, sp, rwSender, metrics, logger)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if testutil.ToFloat64(metrics.SamplesSent) >= 5 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runAgent returned error: %v", err)
	}

	if receivedSamples.Load() < 5 {
		t.Errorf("expected at least 5 delivered samples (CPU+Memory), got %d", receivedSamples.Load())
	}
	if persisted := testutil.ToFloat64(metrics.SamplesPersisted); persisted < 5 {
		t.Errorf("SamplesPersisted = %v, want >= 5", persisted)
	}
	if sent := testutil.ToFloat64(metrics.SamplesSent); sent != testutil.ToFloat64(metrics.SamplesPersisted) {
		t.Errorf("SamplesSent (%v) != SamplesPersisted (%v)", sent, testutil.ToFloat64(metrics.SamplesPersisted))
	}
	if up := testutil.ToFloat64(metrics.AgentUp); up != 0 {
		t.Errorf("AgentUp after shutdown = %v, want 0", up)
	}
}

func TestRunAgentBuffersDuringOutageSurvivesRestartAndReplays(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(false) // Prometheus starts DOWN
	var receivedSamples atomic.Int64

	promSrv := newMockPromServer(t, &healthy, &receivedSamples)
	defer promSrv.Close()

	spoolDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Run #1: Prometheus is down; Pulse must persist samples to disk without blocking collection.
	m1 := telemetry.NewMetrics()
	sp1, err := spool.Open(spool.Options{
		Dir:         spoolDir,
		MaxBytes:    10 * 1024 * 1024,
		DisableSync: true,
		Metrics:     m1,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("spool.Open(1): %v", err)
	}

	s1, err := sender.NewRemoteWriteSender(sender.Options{
		Endpoint:       promSrv.URL,
		Timeout:        500 * time.Millisecond,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
		MaxAttempts:    1,
		Metrics:        m1,
	})
	if err != nil {
		t.Fatalf("sender(1): %v", err)
	}

	cfg := config.Config{
		HostID:              "test-host",
		CollectionInterval:  80 * time.Millisecond,
		InternalListenAddr:  "127.0.0.1:0",
		RemoteWriteURL:      promSrv.URL,
		SpoolDir:            spoolDir,
		SpoolMaxBytes:       10 * 1024 * 1024,
		RetryInitialBackoff: 20 * time.Millisecond,
	}

	collectors := []collector.Collector{
		collector.NewMemoryCollector("test-host"),
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	errCh1 := make(chan error, 1)
	go func() {
		errCh1 <- runAgent(ctx1, cfg, collectors, sp1, s1, m1, logger)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if testutil.ToFloat64(m1.SamplesPersisted) >= 8 { // >= 2 cycles of 4 memory metrics
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel1()
	if err := <-errCh1; err != nil {
		t.Fatalf("runAgent(1): %v", err)
	}
	_ = sp1.Close()

	persistedDuringOutage := int64(testutil.ToFloat64(m1.SamplesPersisted))
	if persistedDuringOutage < 8 {
		t.Fatalf("expected >= 8 persisted samples during outage, got %d", persistedDuringOutage)
	}
	if receivedSamples.Load() != 0 {
		t.Fatalf("expected 0 samples received while Prometheus down, got %d", receivedSamples.Load())
	}

	// Run #2: Prometheus recovers and agent restarts against the same spool directory.
	healthy.Store(true)
	m2 := telemetry.NewMetrics()
	sp2, err := spool.Open(spool.Options{
		Dir:         spoolDir,
		MaxBytes:    10 * 1024 * 1024,
		DisableSync: true,
		Metrics:     m2,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("spool.Open(2): %v", err)
	}
	defer sp2.Close()

	s2, err := sender.NewRemoteWriteSender(sender.Options{
		Endpoint:       promSrv.URL,
		Timeout:        2 * time.Second,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		MaxAttempts:    3,
		Metrics:        m2,
	})
	if err != nil {
		t.Fatalf("sender(2): %v", err)
	}

	cfg.CollectionInterval = 5 * time.Second // 1 new cycle + replay of all buffered batches
	ctx2, cancel2 := context.WithCancel(context.Background())
	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- runAgent(ctx2, cfg, collectors, sp2, s2, m2, logger)
	}()

	wantMinimum := persistedDuringOutage + 4
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if receivedSamples.Load() >= wantMinimum {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel2()
	if err := <-errCh2; err != nil {
		t.Fatalf("runAgent(2): %v", err)
	}

	if got := receivedSamples.Load(); got < wantMinimum {
		t.Errorf("replayed + new received samples = %d, want >= %d", got, wantMinimum)
	}
}

func TestRunAgentRetiresPermanentlyRejectedBatch(t *testing.T) {
	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("invalid series"))
	}))
	defer promSrv.Close()

	metrics := telemetry.NewMetrics()
	sp, err := spool.Open(spool.Options{
		Dir:         t.TempDir(),
		MaxBytes:    1024 * 1024,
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
		HostID:              "reject-host",
		CollectionInterval:  5 * time.Second,
		InternalListenAddr:  "127.0.0.1:0",
		PprofListenAddr:     "127.0.0.1:0",
		RemoteWriteURL:      promSrv.URL,
		RetryInitialBackoff: 10 * time.Millisecond,
	}

	collectors := []collector.Collector{
		collector.NewMemoryCollector("reject-host"),
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		errCh <- runAgent(ctx, cfg, collectors, sp, rwSender, metrics, logger)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if testutil.ToFloat64(metrics.SamplesRejected) >= 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runAgent: %v", err)
	}

	if got := testutil.ToFloat64(metrics.SamplesRejected); got < 4 {
		t.Errorf("SamplesRejected = %v, want >= 4", got)
	}
	if sent := testutil.ToFloat64(metrics.SamplesSent); sent != 0 {
		t.Errorf("SamplesSent = %v, want 0", sent)
	}
	if retries := testutil.ToFloat64(metrics.SendRetries); retries != 0 {
		t.Errorf("SendRetries = %v, want 0 for permanent 4xx", retries)
	}
}

func TestRunAgentFailsOnInvalidMetricsAddr(t *testing.T) {
	metrics := telemetry.NewMetrics()
	sp, err := spool.Open(spool.Options{
		Dir:         t.TempDir(),
		MaxBytes:    1024 * 1024,
		DisableSync: true,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatalf("spool.Open: %v", err)
	}
	defer sp.Close()

	rwSender, err := sender.NewRemoteWriteSender(sender.Options{
		Endpoint: "http://127.0.0.1:9090/api/v1/write",
		Metrics:  metrics,
	})
	if err != nil {
		t.Fatalf("NewRemoteWriteSender: %v", err)
	}

	cfg := config.Config{
		HostID:              "invalid-addr-host",
		CollectionInterval:  time.Second,
		InternalListenAddr:  "127.0.0.1:-1",
		RemoteWriteURL:      "http://127.0.0.1:9090/api/v1/write",
		RetryInitialBackoff: 10 * time.Millisecond,
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := runAgent(context.Background(), cfg, nil, sp, rwSender, metrics, logger); err == nil {
		t.Fatal("expected error when internal metrics address is invalid, got nil")
	}
}

func TestRunWithArgsCLIConfigAndErrors(t *testing.T) {
	if err := runWithArgs(context.Background(), []string{"-unknown-flag"}, io.Discard, io.Discard); err == nil {
		t.Fatal("expected error for unknown CLI flag")
	}
	if err := runWithArgs(context.Background(), []string{"-config", filepath.Join(t.TempDir(), "missing.yaml")}, io.Discard, io.Discard); err == nil {
		t.Fatal("expected error for missing config file")
	}

	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer promSrv.Close()

	spoolDir := filepath.ToSlash(filepath.Join(t.TempDir(), "spool"))
	cfgPath := filepath.Join(t.TempDir(), "pulse.yaml")
	yamlBody := fmt.Sprintf(`
host_id: cli-test-host
collection_interval: 5s
log_level: info
internal_listen_addr: 127.0.0.1:0
remote_write_url: %s
remote_write_timeout: 2s
retry_initial_backoff: 10ms
retry_max_backoff: 50ms
retry_max_attempts: 1
spool_dir: %s
spool_max_bytes: 1048576
`, promSrv.URL, spoolDir)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithArgs(ctx, []string{"-config", cfgPath}, io.Discard, io.Discard)
	}()

	time.Sleep(100 * time.Millisecond)
	cancel()

	if err := <-errCh; err != nil {
		t.Fatalf("runWithArgs returned error: %v", err)
	}
}

type transientFailSender struct {
	err error
}

func (s transientFailSender) Send(context.Context, []collector.Sample) error {
	return s.err
}

func TestCollectAndPersistAndDeliveryLoopEdgeCases(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	metrics := telemetry.NewMetrics()

	sp, err := spool.Open(spool.Options{
		Dir:         t.TempDir(),
		MaxBytes:    1024 * 1024,
		DisableSync: true,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatalf("spool.Open: %v", err)
	}

	// Failing collector produces 0 samples and increments CollectorFailures.
	collectAndPersist(context.Background(), time.Second, []collector.Collector{failingCollector{name: "failing"}}, sp, metrics, logger)
	if got := testutil.ToFloat64(metrics.CollectorFailures.WithLabelValues("failing")); got != 1 {
		t.Errorf("CollectorFailures = %v, want 1", got)
	}

	// Append error when spool is closed is logged and handled without panic.
	_ = sp.Close()
	collectAndPersist(context.Background(), time.Second, []collector.Collector{collector.NewMemoryCollector("h1")}, sp, metrics, logger)

	// runDeliveryLoop with idleRetryPause <= 0 cancels cleanly during retry wait.
	sp2, err := spool.Open(spool.Options{
		Dir:         t.TempDir(),
		MaxBytes:    1024 * 1024,
		DisableSync: true,
	})
	if err != nil {
		t.Fatalf("spool.Open(2): %v", err)
	}
	defer sp2.Close()

	sample := collector.NewSample(collector.MetricCPUUtilizationPercent, collector.MetricGauge, 10, time.Now().UTC(), "h1", nil)
	if err := sp2.Append([]collector.Sample{sample}); err != nil {
		t.Fatalf("sp2.Append: %v", err)
	}

	loopCtx, cancelLoop := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		runDeliveryLoop(loopCtx, sp2, transientFailSender{err: errors.New("backend down")}, 0, logger)
	}()

	time.Sleep(50 * time.Millisecond)
	cancelLoop()
	select {
	case <-loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("runDeliveryLoop did not exit on context cancel")
	}

	// runWithArgs fails cleanly when spool_dir cannot be opened.
	fileAsDir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(fileAsDir, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	cfgPath := filepath.Join(t.TempDir(), "bad-spool.yaml")
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf("host_id: h1\nspool_dir: %s\n", filepath.ToSlash(fileAsDir))), 0o600); err != nil {
		t.Fatalf("WriteFile cfg: %v", err)
	}
	if err := runWithArgs(context.Background(), []string{"-config", cfgPath}, io.Discard, io.Discard); err == nil {
		t.Fatal("expected runWithArgs error when spool_dir is a file")
	}
	if err := runWithArgs(context.Background(), []string{"-h"}, io.Discard, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("runWithArgs(-h) = %v, want flag.ErrHelp", err)
	}

	// runDeliveryLoop logs Ack error cleanly if spool closes during Send.
	sp3, err := spool.Open(spool.Options{Dir: t.TempDir(), MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("spool.Open(3): %v", err)
	}
	if err := sp3.Append([]collector.Sample{sample}); err != nil {
		t.Fatalf("sp3.Append: %v", err)
	}
	loopCtx3, cancelLoop3 := context.WithCancel(context.Background())
	runDeliveryLoop(loopCtx3, sp3, closeSpoolSender{sp: sp3, err: nil, cancel: cancelLoop3}, 10*time.Millisecond, logger)

	sp4, err := spool.Open(spool.Options{Dir: t.TempDir(), MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("spool.Open(4): %v", err)
	}
	if err := sp4.Append([]collector.Sample{sample}); err != nil {
		t.Fatalf("sp4.Append: %v", err)
	}
	loopCtx4, cancelLoop4 := context.WithCancel(context.Background())
	runDeliveryLoop(loopCtx4, sp4, closeSpoolSender{sp: sp4, err: sender.ErrPermanent, cancel: cancelLoop4}, 10*time.Millisecond, logger)

	// runDeliveryLoop exits immediately if ctx is canceled during a transient Send failure.
	sp5, err := spool.Open(spool.Options{Dir: t.TempDir(), MaxBytes: 1024 * 1024, DisableSync: true})
	if err != nil {
		t.Fatalf("spool.Open(5): %v", err)
	}
	defer sp5.Close()
	if err := sp5.Append([]collector.Sample{sample}); err != nil {
		t.Fatalf("sp5.Append: %v", err)
	}
	loopCtx5, cancelLoop5 := context.WithCancel(context.Background())
	runDeliveryLoop(loopCtx5, sp5, closeSpoolSender{sp: sp5, err: errors.New("transient fail"), cancel: cancelLoop5}, time.Second, logger)

	// runAgent logs pprof server error without aborting the agent when pprof addr is invalid.
	pprofErrCtx, cancelPprofErr := context.WithCancel(context.Background())
	pprofDone := make(chan error, 1)
	go func() {
		pprofDone <- runAgent(pprofErrCtx, config.Config{
			HostID:              "pprof-fail-host",
			CollectionInterval:  5 * time.Second,
			InternalListenAddr:  "127.0.0.1:0",
			PprofListenAddr:     "127.0.0.1:-1",
			RemoteWriteURL:      "http://127.0.0.1:9090/api/v1/write",
			RetryInitialBackoff: 10 * time.Millisecond,
		}, nil, sp5, closeSpoolSender{sp: sp5, err: nil, cancel: func() {}}, metrics, logger)
	}()
	time.Sleep(40 * time.Millisecond)
	cancelPprofErr()
	if err := <-pprofDone; err != nil {
		t.Errorf("runAgent with invalid pprof addr returned error: %v", err)
	}
}

type closeSpoolSender struct {
	sp     *spool.DiskSpool
	err    error
	cancel context.CancelFunc
}

func (s closeSpoolSender) Send(context.Context, []collector.Sample) error {
	_ = s.sp.Close()
	s.cancel()
	return s.err
}
