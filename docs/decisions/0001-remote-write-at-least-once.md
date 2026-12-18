# ADR 0001: Prometheus Remote Write 1.0 & At-Least-Once Delivery

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

Pulse must reliably deliver Linux host metrics from edge/compute hosts to Prometheus across transient network partitions, endpoint restarts, and rate limiting (`HTTP 429`).

## Decision

1. **Protocol**: Use Prometheus Remote Write 1.0 (`prompb.WriteRequest` serialized with Protobuf and compressed with block Snappy), sending `Content-Type: application/x-protobuf`, `Content-Encoding: snappy`, and `X-Prometheus-Remote-Write-Version: 0.1.0`.
2. **Error Classification**:
   - `2xx`: Acknowledged; samples may be deleted from the local spool.
   - `429`, `5xx`, and network/timeout errors: Transient; retried with exponential backoff and randomized full jitter. Unacknowledged samples are preserved.
   - Other `4xx` (`400`, `401`, `403`, `404`, `422`, etc.): Permanent rejection; not retried indefinitely, counted in `pulse_agent_samples_rejected_total`.
3. **Ordering**: Within each `WriteRequest`, labels are sorted lexicographically and samples per time series are sorted by UTC millisecond timestamp ascending.

## Consequences: At-Least-Once Delivery & Duplicate Samples

Because Remote Write 1.0 has no distributed two-phase commit between Prometheus ingestion and the client acknowledgment, Pulse provides **at-least-once** delivery (paired with its local segmented disk spool in `internal/spool`), not exactly-once:

- **Duplicate scenario**: If Prometheus writes a batch to its TSDB/WAL and the network connection drops or Pulse crashes before reading the `2xx` HTTP response, Pulse treats the batch as unacknowledged and replays it on recovery.
- **Prometheus behavior**: Modern Prometheus handles identical duplicate samples `(series, timestamp, identical value)` idempotently during ingestion/compaction, while genuinely conflicting values at the exact same timestamp may be rejected (`out of order` / `duplicate sample for timestamp`) unless within configured out-of-order rules.
- **Verification impact**: During acceptance testing (e.g., 10-minute Prometheus outage), total HTTP sends may exceed unique collected samples due to in-flight retries, so verification compares unique `(metric, labels, timestamp)` tuples persisted vs. ingested.
