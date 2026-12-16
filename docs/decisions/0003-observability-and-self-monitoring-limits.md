# ADR 0003: Self-Monitoring & Limitations of Prometheus Monitoring Prometheus

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

Pulse exposes internal health metrics on a local-only `/metrics` endpoint, scraped by Prometheus and used to evaluate alert rules (`PulseAgentHeartbeatMissing`, `PulseSamplesDropped`, `PulseExcessiveCollectionFailures`, `PulseSpoolApproachingCapacity`).

## Anti-Flapping Alert Design

Short network blips should not trigger pages:
- `PulseAgentHeartbeatMissing` requires the heartbeat age to exceed `60s` **for `1m`** (`for: 1m`).
- `PulseExcessiveCollectionFailures` requires `>= 3` failures in `5m` sustained **for `2m`**.
- `PulseSpoolApproachingCapacity` requires `> 80%` utilization sustained **for `2m`**.
- Alertmanager applies `group_wait: 30s` and `repeat_interval: 4h` to coalesce burst alerts.

## Limitations of Monitoring Prometheus with Prometheus Itself

1. **Single Failure Domain ("Who Watches the Watchman")**:
   - Prometheus evaluates `alerts.yml` in-process and pushes firing alerts to Alertmanager. If the Prometheus container crashes, OOMs, deadlocks, or fills its TSDB disk, **all alerts stop firing**—including `PulseAgentHeartbeatMissing`.
2. **Network Partition Blindness**:
   - If the network path between Prometheus and Alertmanager fails, Prometheus continues evaluating rules internally, but notifications never leave the host.
3. **Host-Local Resource Contention**:
   - When Prometheus and Pulse share a host, host-wide disk exhaustion can simultaneously stall Prometheus TSDB compaction and fill Pulse's disk spool.

## Production Mitigations

- Run an external **Watchdog / Dead-Man's-Switch** alert (`vector(1)` always firing to an external SaaS heartbeat receiver like PagerDuty/Healthchecks.io) that alerts when Prometheus stops sending heartbeats.
- Isolate Prometheus/Alertmanager on separate infrastructure from monitored hosts and run Alertmanager in a gossip-based HA cluster.
