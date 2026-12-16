# Architecture Overview

This document tracks the evolving architecture of Pulse across implementation phases.

## Design Principles

1. **Failure Isolation**: Each collector runs independently; an error in one collector is logged and counted without blocking or crashing sibling collectors.
2. **Durability Before Delivery**: Samples are persisted locally before remote transmission is attempted (implemented in Phase 5).
3. **At-Least-Once Delivery**: Unacknowledged samples remain on disk until Prometheus returns HTTP 2xx. Duplicate delivery is possible on crash/retry after server ingest and is documented in detail in Phase 4–5.
4. **Explicit Context Propagation**: All collection, I/O, and network operations accept `context.Context` for cancellation and deadlines.

## Phase 3 State

In Phase 3, `internal/collector` provides independent `CPUCollector`, `MemoryCollector`, `DiskCollector`, and `NetworkCollector` implementations. `CollectAll` executes collectors concurrently using per-goroutine result slots (`sync.WaitGroup` + `recover()`) so there is no shared-slice lock contention and a failure or panic in one collector cannot affect sibling collectors.
