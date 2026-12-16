package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/config"
)

const defaultCPUSampleWindow = 500 * time.Millisecond

func main() {
	if err := runMain(); err != nil {
		fmt.Fprintf(os.Stderr, "pulse: %v\n", err)
		os.Exit(1)
	}
}

func runMain() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	collectors := []collector.Collector{
		collector.NewCPUCollector(cfg.HostID, defaultCPUSampleWindow),
		collector.NewMemoryCollector(cfg.HostID),
		collector.NewDiskCollector(cfg.HostID, logger),
		collector.NewNetworkCollector(cfg.HostID),
	}

	return runAgent(ctx, cfg, collectors, logger)
}

func runAgent(
	ctx context.Context,
	cfg config.Config,
	collectors []collector.Collector,
	logger *slog.Logger,
) error {
	logger.Info("starting pulse agent",
		slog.String("host", cfg.HostID),
		slog.Duration("collection_interval", cfg.CollectionInterval),
		slog.Int("collectors", len(collectors)),
	)

	collectAndLog(ctx, cfg.CollectionInterval, collectors, logger)

	ticker := time.NewTicker(cfg.CollectionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("shutting down pulse agent", slog.String("reason", ctx.Err().Error()))
			return nil
		case <-ticker.C:
			collectAndLog(ctx, cfg.CollectionInterval, collectors, logger)
		}
	}
}

func collectAndLog(
	ctx context.Context,
	collectionInterval time.Duration,
	collectors []collector.Collector,
	logger *slog.Logger,
) {
	// Bound each collection pass to the configured interval so a stalled collector
	// cannot accumulate unbounded work across ticks.
	collectCtx, cancel := context.WithTimeout(ctx, collectionInterval)
	defer cancel()

	samples, failures := collector.CollectAll(collectCtx, collectors, logger)
	for _, s := range samples {
		logger.Info("collected sample",
			slog.String("metric", s.Name),
			slog.String("type", string(s.Type)),
			slog.Float64("value", s.Value),
			slog.String("labels", formatLabels(s.Labels)),
			slog.Time("timestamp", s.Timestamp),
		)
	}

	if failures > 0 {
		logger.Warn("collection cycle completed with errors",
			slog.Int("samples", len(samples)),
			slog.Int("failures", failures),
		)
	}
}

func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, labels[k]))
	}
	return strings.Join(parts, ",")
}
