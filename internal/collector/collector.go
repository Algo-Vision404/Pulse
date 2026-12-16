package collector

import (
	"context"
	"log/slog"
)

// Collector defines an independent host metrics source.
// Implementations must respect context cancellation and avoid holding global state
// that prevents safe concurrent or isolated execution.
type Collector interface {
	// Name returns the stable identifier for this collector (e.g., "cpu", "memory").
	Name() string
	// Collect gathers one or more timestamped metric samples.
	Collect(ctx context.Context) ([]Sample, error)
}

// CollectAll executes each collector independently, returning all gathered samples
// and the count of collectors that failed. A failure in one collector never aborts others.
func CollectAll(ctx context.Context, collectors []Collector, logger *slog.Logger) ([]Sample, int) {
	var allSamples []Sample
	failures := 0

	for _, c := range collectors {
		if ctx.Err() != nil {
			break
		}

		samples, err := c.Collect(ctx)
		if err != nil {
			failures++
			if logger != nil {
				logger.Error("collector failed",
					slog.String("collector", c.Name()),
					slog.Any("error", err),
				)
			}
			continue
		}

		allSamples = append(allSamples, samples...)
	}

	return allSamples, failures
}
