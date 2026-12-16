package collector

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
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

// CollectorFailure records an error from a named collector during a collection cycle.
type CollectorFailure struct {
	Collector string
	Err       error
}

type collectResult struct {
	samples []Sample
	err     error
}

// CollectAll executes all collectors concurrently and independently, returning all gathered
// samples and any per-collector failures (including recovered panics).
// A failure in one collector never aborts or blocks sibling collectors.
func CollectAll(ctx context.Context, collectors []Collector, logger *slog.Logger) ([]Sample, []CollectorFailure) {
	if len(collectors) == 0 {
		return nil, nil
	}

	results := make([]collectResult, len(collectors))
	var wg sync.WaitGroup

	for i, c := range collectors {
		wg.Add(1)
		go func(idx int, col Collector) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					results[idx].err = fmt.Errorf("collector %q panicked: %v", col.Name(), r)
				}
			}()

			if ctx.Err() != nil {
				results[idx].err = ctx.Err()
				return
			}

			samples, err := col.Collect(ctx)
			results[idx] = collectResult{
				samples: samples,
				err:     err,
			}
		}(i, c)
	}

	wg.Wait()

	var allSamples []Sample
	var failures []CollectorFailure
	for i, res := range results {
		if res.err != nil {
			name := collectors[i].Name()
			failures = append(failures, CollectorFailure{
				Collector: name,
				Err:       res.err,
			})
			if logger != nil {
				logger.Error("collector failed",
					slog.String("collector", name),
					slog.Any("error", res.err),
				)
			}
			continue
		}
		allSamples = append(allSamples, res.samples...)
	}

	return allSamples, failures
}
