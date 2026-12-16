# Requirements Summary

## Functional Requirements

- Collect CPU, Memory, Disk, and Network host metrics every 10 seconds with UTC timestamps and `host` label.
- Persist samples to a bounded, crash-safe segmented disk spool before transmission.
- Deliver samples via Prometheus Remote Write 1.0 (Protobuf + Snappy) with exponential backoff + jitter.
- Expose internal agent self-observability metrics on a local-only Prometheus scrape endpoint.
- Provide Docker Compose stack with Prometheus, Grafana, and Alertmanager + alerting rules.

## Non-Functional Targets

- Memory usage: `< 50 MB` under normal workload.
- CPU usage: `< 1%` of one CPU core under normal workload.
- Verified with `pprof`, Go benchmarks, unit tests, and integration/failure tests.
