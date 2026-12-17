package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/config"
	"github.com/kop/pulse/internal/sender"
	"github.com/kop/pulse/internal/spool"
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runWithArgs(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		return err
	}
	return nil
}

func runWithArgs(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("pulse", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to optional YAML configuration file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	metrics := telemetry.NewMetrics()
	diskSpool, err := spool.Open(spool.Options{
		Dir:      cfg.SpoolDir,
		MaxBytes: cfg.SpoolMaxBytes,
		Metrics:  metrics,
		Logger:   logger,
	})
	if err != nil {
		return fmt.Errorf("open disk spool: %w", err)
	}
	defer func() {
		if closeErr := diskSpool.Close(); closeErr != nil {
			logger.Error("failed to close disk spool", slog.Any("error", closeErr))
		}
	}()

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

	return runAgent(ctx, cfg, collectors, diskSpool, rwSender, metrics, logger)
}

func runAgent(
	ctx context.Context,
	cfg config.Config,
	collectors []collector.Collector,
	sp *spool.DiskSpool,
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

	if cfg.PprofListenAddr != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := telemetry.ServePprof(agentCtx, cfg.PprofListenAddr, logger); err != nil {
				logger.Error("pprof server failed", slog.Any("error", err))
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		runDeliveryLoop(agentCtx, sp, rwSender, cfg.RetryInitialBackoff, logger)
	}()

	logger.Info("starting pulse agent",
		slog.String("host", cfg.HostID),
		slog.Duration("collection_interval", cfg.CollectionInterval),
		slog.String("remote_write_url", cfg.RemoteWriteURL),
		slog.String("spool_dir", cfg.SpoolDir),
		slog.Int64("spool_max_bytes", cfg.SpoolMaxBytes),
		slog.String("internal_listen_addr", cfg.InternalListenAddr),
		slog.Int("collectors", len(collectors)),
	)

	collectAndPersist(agentCtx, cfg.CollectionInterval, collectors, sp, metrics, logger)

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
			collectAndPersist(agentCtx, cfg.CollectionInterval, collectors, sp, metrics, logger)
		}
	}
}

func collectAndPersist(
	ctx context.Context,
	collectionInterval time.Duration,
	collectors []collector.Collector,
	sp *spool.DiskSpool,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) {
	metrics.RecordHeartbeat(time.Now().UTC())

	collectCtx, cancel := context.WithTimeout(ctx, collectionInterval)
	defer cancel()

	samples, failures := collector.CollectAll(collectCtx, collectors, logger)
	if len(samples) > 0 {
		metrics.SamplesCollected.Add(float64(len(samples)))
	}
	for _, f := range failures {
		metrics.CollectorFailures.WithLabelValues(f.Collector).Inc()
	}

	if len(samples) == 0 {
		return
	}

	if err := sp.Append(samples); err != nil {
		logger.Error("failed to persist samples to disk spool",
			slog.Int("samples", len(samples)),
			slog.Any("error", err),
		)
		return
	}

	logger.Debug("persisted sample batch to disk spool",
		slog.Int("samples", len(samples)),
		slog.Int("collector_failures", len(failures)),
	)
}

func runDeliveryLoop(
	ctx context.Context,
	sp *spool.DiskSpool,
	rwSender sender.Sender,
	idleRetryPause time.Duration,
	logger *slog.Logger,
) {
	if idleRetryPause <= 0 {
		idleRetryPause = time.Second
	}

	for {
		batch, err := sp.ReadNext(ctx)
		if err != nil {
			return
		}

		sendErr := rwSender.Send(ctx, batch.Samples)
		if sendErr == nil {
			if ackErr := sp.Ack(batch); ackErr != nil && logger != nil {
				logger.Error("failed to acknowledge delivered spool batch", slog.Any("error", ackErr))
			}
			continue
		}

		if errors.Is(sendErr, sender.ErrPermanent) {
			if logger != nil {
				logger.Error("retiring permanently rejected batch from spool",
					slog.Int("samples", len(batch.Samples)),
					slog.Any("error", sendErr),
				)
			}
			if ackErr := sp.Ack(batch); ackErr != nil && logger != nil {
				logger.Error("failed to retire rejected spool batch", slog.Any("error", ackErr))
			}
			continue
		}

		if ctx.Err() != nil {
			return
		}

		if logger != nil {
			logger.Warn("remote write unavailable; retaining batch in spool",
				slog.Int("samples", len(batch.Samples)),
				slog.Duration("retry_pause", idleRetryPause),
				slog.Any("error", sendErr),
			)
		}

		timer := time.NewTimer(idleRetryPause)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
