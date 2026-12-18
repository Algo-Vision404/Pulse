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

func TestPprofHandlerIsolationAndRoutes(t *testing.T) {
	handler := PprofHandler()
	metricsHandler := NewMetrics().Handler()

	// Ensure the internal metrics handler does not expose pprof routes.
	metricsReq := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	metricsRec := httptest.NewRecorder()
	metricsHandler.ServeHTTP(metricsRec, metricsReq)
	if metricsRec.Code != http.StatusNotFound {
		t.Errorf("Metrics().Handler() GET /debug/pprof/ status = %d, want 404", metricsRec.Code)
	}

	// Ensure the pprof handler does not expose /metrics.
	pprofMetricsReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	pprofMetricsRec := httptest.NewRecorder()
	handler.ServeHTTP(pprofMetricsRec, pprofMetricsReq)
	if pprofMetricsRec.Code != http.StatusNotFound {
		t.Errorf("PprofHandler() GET /metrics status = %d, want 404", pprofMetricsRec.Code)
	}

	for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", path, rec.Code)
		}
		if path == "/debug/pprof/" && !strings.Contains(rec.Body.String(), "goroutine") {
			t.Errorf("expected /debug/pprof/ index to reference goroutine profile")
		}
	}
}

func TestServePprofGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		done <- ServePprof(ctx, "127.0.0.1:0", logger)
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServePprof returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServePprof did not shut down within 2s")
	}
}

func TestServePprofInvalidAddr(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := ServePprof(ctx, "127.0.0.1:-1", nil); err == nil {
		t.Fatal("expected error for invalid pprof listen address, got nil")
	}
}
