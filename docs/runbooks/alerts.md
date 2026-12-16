# Pulse Alert Runbook

## `PulseAgentHeartbeatMissing` (critical)

- **Trigger:** `time() - pulse_agent_heartbeat_timestamp_seconds > 60` or `absent(pulse_agent_up)` for `1m`.
- **Impact:** Agent stopped collecting metrics or Prometheus cannot scrape `/metrics`.
- **Triage:**
  1. Check if the `pulse` process is running on the host and inspect logs (`PULSE_LOG_LEVEL=debug`).
  2. Verify `http://127.0.0.1:9108/healthz` responds `ok`.
  3. On Linux Docker Compose setups, confirm `PULSE_INTERNAL_LISTEN_ADDR` is reachable from the Prometheus container via `host.docker.internal:9108`.

## `PulseSamplesDropped` (warning)

- **Trigger:** `increase(pulse_agent_samples_dropped_total[5m]) > 0` for `1m`.
- **Impact:** Samples were evicted due to `PULSE_SPOOL_MAX_BYTES` being reached during an outage, or skipped due to disk corruption.
- **Triage:**
  1. Inspect `pulse_agent_spool_bytes` vs `pulse_agent_spool_max_bytes` and check Prometheus Remote Write availability.
  2. Check agent logs for `evicted oldest spool segment` vs `payload checksum mismatch`.
  3. Restore Remote Write connectivity or increase `PULSE_SPOOL_MAX_BYTES`.

## `PulseExcessiveCollectionFailures` (warning)

- **Trigger:** `sum by (collector) (increase(pulse_agent_collector_failures_total[5m])) >= 3` for `2m`.
- **Impact:** One host collector (`cpu`, `memory`, `disk`, or `network`) is repeatedly failing while sibling collectors continue operating.
- **Triage:**
  1. Filter logs by `collector=<name>` to inspect the underlying OS/procfs error.
  2. For `disk` collector errors, verify mountpoint permissions or stale FUSE/NFS mounts.

## `PulseSpoolApproachingCapacity` (warning)

- **Trigger:** `pulse_agent_spool_bytes / clamp_min(pulse_agent_spool_max_bytes, 1) > 0.8` for `2m`.
- **Impact:** Local disk buffer will begin dropping oldest segments once utilization reaches 100%.
- **Triage:**
  1. Check `pulse_agent_send_retries_total` and `pulse_agent_samples_sent_total` to see whether Remote Write delivery is stalled.
  2. Verify Prometheus is up and `--web.enable-remote-write-receiver` is enabled, and check `storage.tsdb.out_of_order_time_window` for rejected out-of-order batches.
