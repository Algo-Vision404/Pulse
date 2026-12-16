# Architecture Overview

This document tracks the evolving architecture of Pulse across implementation phases.

## Design Principles

1. **Failure Isolation**: Each collector runs independently; an error in one collector is logged and counted without blocking or crashing sibling collectors.
2. **Durability Before Delivery**: Samples are persisted locally before remote transmission is attempted (implemented in Phase 5).
3. **At-Least-Once Delivery**: Unacknowledged samples remain on disk until Prometheus returns HTTP 2xx. Duplicate delivery is possible on crash/retry after server ingest and is documented in detail in Phase 4–5.
4. **Explicit Context Propagation**: All collection, I/O, and network operations accept `context.Context` for cancellation and deadlines.

## Phase 4 State

In Phase 4, collected samples are encoded into sorted `prompb.WriteRequest` payloads, Snappy-compressed, and transmitted to Prometheus via `internal/sender` with jittered exponential backoff. Pulse also exposes its own self-observability metrics on a loopback-only HTTP `/metrics` endpoint via `internal/telemetry`. See [ADR 0001](decisions/0001-remote-write-at-least-once.md) for at-least-once delivery semantics.
