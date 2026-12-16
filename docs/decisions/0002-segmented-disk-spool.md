# ADR 0002: Segmented Disk Spool & Durability Guarantees

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

Pulse must continue collecting and persisting Linux host metrics during Prometheus or network outages, survive agent restarts without losing persisted batches, bound local disk usage, and handle partial or corrupted writes safely.

## Decision

Implement a segmented write-ahead disk spool (`internal/spool`) with:

1. **Sequential WAL Segments (`seg-0000000000000001.wal`, ...)**:
   - Each sample batch is framed with a 20-byte header (`PLS\x01`, `SampleCount`, `PayloadLen`, `HeaderCRC32C`, `PayloadCRC32C`) followed by compact binary sample records.
   - Separating `HeaderCRC32C` from `PayloadCRC32C` ensures corrupt length fields are rejected before allocating memory, and known-size corrupted payloads can be skipped cleanly while recovering subsequent records.
   - Active segments rotate at `SegmentMaxBytes` (default `4 MiB`).
2. **Atomic Acknowledgment Cursor (`ack.state`)**:
   - Stores `(SegmentID, Offset)` plus CRC32C, written via temp file + `fsync` + atomic `os.Rename`.
   - Sealed segments are deleted only after all records inside them are acknowledged via `Ack`.
3. **Bounded Disk Usage (`PULSE_SPOOL_MAX_BYTES`)**:
   - When appending a batch would exceed `MaxBytes`, the oldest segment(s) are evicted first and their unacknowledged sample counts are added to `pulse_agent_samples_dropped_total`.

## Durability Guarantees

- **Persist Before Send**: `Append` writes and calls `fsync` (unless `DisableSync` is set for unit tests) before returning; the delivery goroutine reads strictly from disk.
- **Interrupted Tail Recovery**: On startup, incomplete frames at the tail of any segment are truncated back to the last valid frame boundary.
- **Corrupt Mid-Segment Tolerance**: Corrupted frames mid-segment are logged, counted in `pulse_agent_samples_dropped_total`, and skipped without discarding valid records later in the segment.
- **Corrupt `ack.state` Fallback**: If `ack.state` is missing or fails checksum verification, the spool replays from the oldest remaining segment (preserving at-least-once semantics).

## Known Limitations

1. **Hardware/OS Write Caching**: `fsync` durability depends on the host filesystem and storage controller honoring flush barriers.
2. **Single-Process Ownership**: `DiskSpool` assumes one Pulse agent process owns `PULSE_SPOOL_DIR` (multi-process concurrent access is unsupported).
3. **Segment-Level Eviction Granularity**: Under capacity pressure, eviction drops whole oldest segments (~25% of `MaxBytes` by default) rather than individual records.
4. **Duplicate Delivery Window**: A crash after Prometheus returns HTTP `2xx` but before `ack.state` is persisted causes that final in-flight batch to be replayed on restart (at-least-once).
5. **No-Loss Boundary**: No-loss applies only to batches successfully persisted within `PULSE_SPOOL_MAX_BYTES` and without unrecoverable media corruption.
