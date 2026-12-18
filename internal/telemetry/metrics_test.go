package telemetry

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposeAllRequiredSeries(t *testing.T) {
	m := NewMetrics()
	m.SamplesCollected.Add(12)
	m.SamplesPersisted.Add(10)
	m.SamplesSent.Add(8)
	m.SamplesRejected.Add(1)
	m.SamplesDropped.Add(1)
	m.SendRetries.Add(3)
	m.SpoolBytes.Set(4096)
	m.SpoolMaxBytes.Set(1048576)
	m.CollectorFailures.WithLabelValues("disk").Inc()
	m.RecordHeartbeat(time.Unix(1700000000, 0).UTC())

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}

	body := rec.Body.String()
	expectedMetrics := []string{
		"pulse_agent_samples_collected_total 12",
		"pulse_agent_samples_persisted_total 10",
		"pulse_agent_samples_sent_total 8",
		"pulse_agent_samples_rejected_total 1",
		"pulse_agent_samples_dropped_total 1",
		"pulse_agent_send_retries_total 3",
		"pulse_agent_spool_bytes 4096",
		"pulse_agent_spool_max_bytes 1.048576e+06",
		`pulse_agent_collector_failures_total{collector="disk"} 1`,
		"pulse_agent_heartbeat_timestamp_seconds 1.7e+09",
		"pulse_agent_up 1",
	}

	for _, want := range expectedMetrics {
		if !strings.Contains(body, want) {
			t.Errorf("expected /metrics output to contain %q\nbody:\n%s", want, body)
		}
	}

	healthReq := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	healthRec := httptest.NewRecorder()
	m.Handler().ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", healthRec.Code)
	}
	resBody, _ := io.ReadAll(healthRec.Body)
	if strings.TrimSpace(string(resBody)) != "ok" {
		t.Errorf("GET /healthz body = %q, want ok", string(resBody))
	}
}

func TestServeMetricsGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	m := NewMetrics()

	done := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		done <- ServeMetrics(ctx, "127.0.0.1:0", m, logger)
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeMetrics returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServeMetrics did not shut down within 2s")
	}
}

func TestServeMetricsInvalidAddrAndNilHeartbeat(t *testing.T) {
	var nilMetrics *Metrics
	nilMetrics.RecordHeartbeat(time.Now())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := ServeMetrics(ctx, "127.0.0.1:-1", NewMetrics(), nil); err == nil {
		t.Fatal("expected error for invalid metrics listen address, got nil")
	}
}
