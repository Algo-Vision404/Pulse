package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/config"
	"github.com/kop/pulse/internal/sender"
	"github.com/kop/pulse/internal/telemetry"
)

const defaultCPUSampleWindow = 500 * time.Millisecond

func main() {
	if err := runMain(); err != nil {
		fmt.Fprintf(os.Stderr, "pulse: %v\n", err)
		os.Exit(1)
	}
}

func runMain() error {
	configPath := flag.String("config", "", "path to optional YAML configuration file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metrics := telemetry.NewMetrics()
	rwSender, err := sender.NewRemoteWriteSender(sender.Options{
		Endpoint:       cfg.RemoteWriteURL,
		Timeout:        cfg.RemoteWriteTimeout,
		InitialBackoff: cfg.RetryInitialBackoff,
		MaxBackoff:     cfg.RetryMaxBackoff,
		MaxAttempts:    cfg.RetryMaxAttempts,
		Metrics:        metrics,
		Logger:         logger,
	})
	if err != nil {
		return fmt.Errorf("create remote write sender: %w", err)
	}

	collectors := []collector.Collector{
		collector.NewCPUCollector(cfg.HostID, defaultCPUSampleWindow),
		collector.NewMemoryCollector(cfg.HostID),
		collector.NewDiskCollector(cfg.HostID, logger),
		collector.NewNetworkCollector(cfg.HostID),
	}

	return runAgent(ctx, cfg, collectors, rwSender, metrics, logger)
}

func runAgent(
	ctx context.Context,
	cfg config.Config,
	collectors []collector.Collector,
	rwSender sender.Sender,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) error {
	agentCtx, cancelAgent := context.WithCancel(ctx)
	defer cancelAgent()

	var wg sync.WaitGroup
	var serverErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := telemetry.ServeMetrics(agentCtx, cfg.InternalListenAddr, metrics, logger); err != nil {
			serverErr = err
			logger.Error("internal metrics server failed", slog.Any("error", err))
			cancelAgent()
		}
	}()

	logger.Info("starting pulse agent",
		slog.String("host", cfg.HostID),
		slog.Duration("collection_interval", cfg.CollectionInterval),
		slog.String("remote_write_url", cfg.RemoteWriteURL),
		slog.String("internal_listen_addr", cfg.InternalListenAddr),
		slog.Int("collectors", len(collectors)),
	)

	collectAndSend(agentCtx, cfg.CollectionInterval, collectors, rwSender, metrics, logger)

	ticker := time.NewTicker(cfg.CollectionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-agentCtx.Done():
			metrics.AgentUp.Set(0)
			wg.Wait()
			if serverErr != nil {
				return serverErr
			}
			logger.Info("shutting down pulse agent", slog.String("reason", agentCtx.Err().Error()))
			return nil
		case <-ticker.C:
			collectAndSend(agentCtx, cfg.CollectionInterval, collectors, rwSender, metrics, logger)
		}
	}
}

func collectAndSend(
	ctx context.Context,
	collectionInterval time.Duration,
	collectors []collector.Collector,
	rwSender sender.Sender,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) {
	metrics.RecordHeartbeat(time.Now().UTC())

	// Bound each cycle so a stalled collector or slow remote endpoint cannot overlap ticks.
	cycleCtx, cancel := context.WithTimeout(ctx, collectionInterval)
	defer cancel()

	samples, failures := collector.CollectAll(cycleCtx, collectors, logger)
	if len(samples) > 0 {
		metrics.SamplesCollected.Add(float64(len(samples)))
	}
	for _, f := range failures {
		metrics.CollectorFailures.WithLabelValues(f.Collector).Inc()
	}

	if len(samples) == 0 {
		return
	}

	if err := rwSender.Send(cycleCtx, samples); err != nil {
		logger.Warn("failed to deliver sample batch",
			slog.Int("samples", len(samples)),
			slog.Any("error", err),
		)
		return
	}

	logger.Debug("delivered sample batch",
		slog.Int("samples", len(samples)),
		slog.Int("collector_failures", len(failures)),
	)
}
