package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Pulse's internal Prometheus self-observability collectors on an isolated registry.
type Metrics struct {
	Registry *prometheus.Registry

	SamplesCollected  prometheus.Counter
	SamplesPersisted  prometheus.Counter
	SamplesSent       prometheus.Counter
	SamplesRejected   prometheus.Counter
	SamplesDropped    prometheus.Counter
	SendRetries       prometheus.Counter
	SpoolBytes        prometheus.Gauge
	SpoolMaxBytes     prometheus.Gauge
	CollectorFailures *prometheus.CounterVec
	HeartbeatSeconds  prometheus.Gauge
	AgentUp           prometheus.Gauge
}

// NewMetrics initializes all internal agent metrics on a dedicated non-global Prometheus registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		Registry: reg,
		SamplesCollected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_agent_samples_collected_total",
			Help: "Total number of metric samples collected by host collectors.",
		}),
		SamplesPersisted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_agent_samples_persisted_total",
			Help: "Total number of metric samples durably persisted to the disk spool.",
		}),
		SamplesSent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_agent_samples_sent_total",
			Help: "Total number of metric samples acknowledged by Prometheus Remote Write.",
		}),
		SamplesRejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_agent_samples_rejected_total",
			Help: "Total number of metric samples permanently rejected with HTTP 4xx.",
		}),
		SamplesDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_agent_samples_dropped_total",
			Help: "Total number of metric samples dropped due to spool capacity limits or corruption.",
		}),
		SendRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_agent_send_retries_total",
			Help: "Total number of Remote Write retry attempts after transient errors.",
		}),
		SpoolBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pulse_agent_spool_bytes",
			Help: "Current disk space consumed by the persistent spool in bytes.",
		}),
		SpoolMaxBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pulse_agent_spool_max_bytes",
			Help: "Configured maximum disk capacity of the persistent spool in bytes.",
		}),
		CollectorFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pulse_agent_collector_failures_total",
			Help: "Total number of collector execution failures or recovered panics.",
		}, []string{"collector"}),
		HeartbeatSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pulse_agent_heartbeat_timestamp_seconds",
			Help: "Unix timestamp in seconds of the most recent agent heartbeat.",
		}),
		AgentUp: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pulse_agent_up",
			Help: "Whether the Pulse agent main loop is active (1 = up, 0 = shutting down).",
		}),
	}

	reg.MustRegister(
		m.SamplesCollected,
		m.SamplesPersisted,
		m.SamplesSent,
		m.SamplesRejected,
		m.SamplesDropped,
		m.SendRetries,
		m.SpoolBytes,
		m.SpoolMaxBytes,
		m.CollectorFailures,
		m.HeartbeatSeconds,
		m.AgentUp,
	)

	// Initialize well-known collector failure series to 0 so rate()/increase() queries work cleanly.
	for _, name := range []string{"cpu", "memory", "disk", "network"} {
		m.CollectorFailures.WithLabelValues(name)
	}

	return m
}

// RecordHeartbeat updates the heartbeat timestamp to the current UTC Unix time and marks AgentUp = 1.
func (m *Metrics) RecordHeartbeat(now time.Time) {
	if m == nil {
		return
	}
	m.AgentUp.Set(1)
	m.HeartbeatSeconds.Set(float64(now.UTC().UnixNano()) / 1e9)
}

// Handler returns an HTTP handler exposing /metrics and /healthz.
func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{
		EnableOpenMetrics: false,
	}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

// ServeMetrics starts the local internal metrics HTTP server and blocks until ctx is cancelled,
// then performs a graceful shutdown.
func ServeMetrics(ctx context.Context, addr string, m *Metrics, logger *slog.Logger) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen internal metrics %q: %w", addr, err)
	}

	srv := &http.Server{
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if logger != nil {
			logger.Info("internal metrics server listening", slog.String("addr", ln.Addr().String()))
		}
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	select {
	case serveErr := <-errCh:
		return serveErr
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown internal metrics server: %w", err)
		}
		return nil
	}
}
