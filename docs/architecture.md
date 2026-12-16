# Architecture Overview

This document tracks the evolving architecture of Pulse across implementation phases.

## Design Principles

1. **Failure Isolation**: Each collector runs independently; an error in one collector is logged and counted without blocking or crashing sibling collectors.
2. **Durability Before Delivery**: Samples are persisted locally before remote transmission is attempted (implemented in Phase 5).
3. **At-Least-Once Delivery**: Unacknowledged samples remain on disk until Prometheus returns HTTP 2xx. Duplicate delivery is possible on crash/retry after server ingest and is documented in detail in Phase 4–5.
4. **Explicit Context Propagation**: All collection, I/O, and network operations accept `context.Context` for cancellation and deadlines.

## Phase 2 State

In Phase 2, the pipeline connects `internal/config` -> `internal/collector` (CPU collector) -> structured log output in `cmd/agent`, validating the core `Collector` interface and `Sample` data model before adding more collectors and downstream storage/transport.
