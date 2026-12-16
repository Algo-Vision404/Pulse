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

type collectResult struct {
	samples []Sample
	err     error
}

// CollectAll executes all collectors concurrently and independently, returning all gathered
// samples and the count of collectors that failed (including recovered panics).
// A failure in one collector never aborts or blocks sibling collectors.
func CollectAll(ctx context.Context, collectors []Collector, logger *slog.Logger) ([]Sample, int) {
	if len(collectors) == 0 {
		return nil, 0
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
	failures := 0
	for i, res := range results {
		if res.err != nil {
			failures++
			if logger != nil {
				logger.Error("collector failed",
					slog.String("collector", collectors[i].Name()),
					slog.Any("error", res.err),
				)
			}
			continue
		}
		allSamples = append(allSamples, res.samples...)
	}

	return allSamples, failures
}
