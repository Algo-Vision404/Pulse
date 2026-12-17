# Architecture Overview

This document describes the Pulse host observability agent architecture and delivery pipeline.

## Design Principles

1. **Failure Isolation**: Each collector runs independently in its own goroutine with panic recovery; an error in one collector is logged and counted (`pulse_agent_collector_failures_total`) without blocking or crashing sibling collectors.
2. **Durability Before Delivery**: Samples are persisted locally to a segmented WAL before remote transmission is attempted.
3. **At-Least-Once Delivery**: Unacknowledged samples remain on disk until Prometheus returns HTTP `2xx` (or are retired on permanent `4xx` rejection). Duplicate delivery is possible on crash/retry after server ingest.
4. **Explicit Context Propagation**: All collection, spool reads, HTTP servers, and network operations accept `context.Context` for cancellation and deadlines.

## End-to-End Pipeline

1. **Collection Loop (`internal/collector`)**: Samples CPU, memory, disk, and network collectors every `CollectionInterval` with UTC timestamps and the `host` label, then appends batches to `internal/spool` (`fsync` before returning unless disabled in tests).
2. **Segmented Disk Spool (`internal/spool`)**: Writes length-prefixed, dual-CRC32C framed WAL segments (`seg-*.wal`) with atomic `ack.state` cursor updates, interrupted-tail truncation on startup, and oldest-segment eviction when `PULSE_SPOOL_MAX_BYTES` is reached.
3. **Delivery Loop (`internal/sender`)**: Reads the oldest unacknowledged batch via `DiskSpool.ReadNext`, encodes `prompb.WriteRequest` with block Snappy compression, retries transient (`429`, `5xx`, network) failures with jittered exponential backoff, and calls `DiskSpool.Ack` upon `2xx` acknowledgment or permanent `4xx` rejection.
4. **Self-Observability & Profiling (`internal/telemetry`)**: Exposes an isolated Prometheus registry on `PULSE_INTERNAL_LISTEN_ADDR` (`/metrics` and `/healthz`) and an optional opt-in `pprof` endpoint on `PULSE_PPROF_LISTEN_ADDR` (`/debug/pprof/`).
5. **Observability Stack (`deploy/`)**: Docker Compose runs Prometheus (with `--web.enable-remote-write-receiver` and `out_of_order_time_window: 30m`), Alertmanager, and Grafana dashboards/alerts.

See [ADR 0001](decisions/0001-remote-write-at-least-once.md), [ADR 0002](decisions/0002-segmented-disk-spool.md), and [ADR 0003](decisions/0003-observability-and-self-monitoring-limits.md) for detailed design decisions and trade-offs.
