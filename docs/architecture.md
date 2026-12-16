# Architecture Overview

This document tracks the evolving architecture of Pulse across implementation phases.

## Design Principles

1. **Failure Isolation**: Each collector runs independently; an error in one collector is logged and counted without blocking or crashing sibling collectors.
2. **Durability Before Delivery**: Samples are persisted locally before remote transmission is attempted (implemented in Phase 5).
3. **At-Least-Once Delivery**: Unacknowledged samples remain on disk until Prometheus returns HTTP 2xx. Duplicate delivery is possible on crash/retry after server ingest and is documented in detail in Phase 4–5.
4. **Explicit Context Propagation**: All collection, I/O, and network operations accept `context.Context` for cancellation and deadlines.

## Phase 5 State

In Phase 5, Pulse runs a decoupled `collectors -> DiskSpool -> RemoteWriteSender` pipeline:

1. **Collection Loop**: Samples all host collectors every `CollectionInterval` and persists batches to `internal/spool` (`fsync` before returning).
2. **Delivery Loop**: Reads the oldest unacknowledged batch via `DiskSpool.ReadNext`, transmits via `RemoteWriteSender.Send`, and calls `DiskSpool.Ack` only upon `2xx` acknowledgment (or permanent `4xx` rejection).

See [ADR 0001](decisions/0001-remote-write-at-least-once.md) and [ADR 0002](decisions/0002-segmented-disk-spool.md) for delivery and durability guarantees.
