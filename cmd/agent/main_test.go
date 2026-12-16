package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/config"
	"github.com/kop/pulse/internal/sender"
	"github.com/kop/pulse/internal/telemetry"
)

func TestRunAgentEndToEndWithMockPrometheus(t *testing.T) {
	var receivedSamples atomic.Int64

	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	defer promSrv.Close()

	metrics := telemetry.NewMetrics()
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
		HostID:             "test-host",
		CollectionInterval: 5 * time.Second,
		InternalListenAddr: "127.0.0.1:0",
		RemoteWriteURL:     promSrv.URL,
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
		errCh <- runAgent(ctx, cfg, collectors, rwSender, metrics, logger)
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
	if sent := testutil.ToFloat64(metrics.SamplesSent); sent < 5 {
		t.Errorf("SamplesSent = %v, want >= 5", sent)
	}
	if collected := testutil.ToFloat64(metrics.SamplesCollected); collected != testutil.ToFloat64(metrics.SamplesSent) {
		t.Errorf("SamplesCollected (%v) != SamplesSent (%v)", collected, testutil.ToFloat64(metrics.SamplesSent))
	}
	if up := testutil.ToFloat64(metrics.AgentUp); up != 0 {
		t.Errorf("AgentUp after shutdown = %v, want 0", up)
	}
}
