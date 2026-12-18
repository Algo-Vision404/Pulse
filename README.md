# Pulse

**A lightweight, crash-safe host observability agent in Go that buffers system telemetry to a segmented disk WAL and delivers it over Prometheus Remote Write 1.0.**

[![Go](https://img.shields.io/badge/Go-1.26.10-00ADD8?logo=go&logoColor=white)](go.mod)
[![Protocol](https://img.shields.io/badge/Prometheus-Remote%20Write%201.0-E6522C?logo=prometheus&logoColor=white)](internal/sender/encode.go)
[![CI](https://github.com/kop/pulse/actions/workflows/ci.yml/badge.svg)](.github/workflows/ci.yml)

---

## Why Pulse?

Edge and compute nodes routinely experience transient network partitions, endpoint restarts, and rate limiting. Pulse decouples **metric collection** from **remote delivery** using a durable local write-ahead log so host telemetry survives downstream outages without unbounded memory or disk growth.

- **Fault-Isolated Collection**: CPU, memory, disk, and network collectors run concurrently with independent panic recovery and failure counters (`pulse_agent_collector_failures_total`).
- **Durability Before Delivery**: Batches are framed with dual CRC32C checksums (`HeaderCRC32C` + `PayloadCRC32C`) and `fsync`-persisted to `seg-*.wal` segments before transmission.
- **Bounded Disk Footprint**: Enforces `PULSE_SPOOL_MAX_BYTES` via oldest-segment eviction while tracking `ack.state` atomically (`tmp` + `fsync` + `os.Rename`).
- **At-Least-Once Remote Write 1.0**: Encodes deterministically sorted `prompb.WriteRequest` payloads with block Snappy compression, retrying `429`/`5xx`/network errors with full-jittered exponential backoff and retiring permanent `4xx` rejections.
- **Isolated Self-Observability**: Exposes `/metrics` and `/healthz` on a dedicated non-global Prometheus registry (`127.0.0.1:9108` by default), plus opt-in `pprof` profiling.

## Contents

- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Metrics & Alerting](#metrics--alerting)
- [Local Observability Stack & Outage Testing](#local-observability-stack--outage-testing)
- [Development & Verification](#development--verification)
- [Repository Layout & Documentation](#repository-layout--documentation)

---

## Architecture

```text
+---------------------------------- PULSE AGENT -----------------------------------+
|                                                                                  |
|  Collectors (10s)         Segmented Disk Spool           Remote Write Sender     |
|  +--------------+         +--------------------+         +--------------------+  |
|  | CPU          |         | seg-0000...0001.wal|         | Protobuf + Snappy  |  |
|  | Memory       +-------->+ Dual-CRC32C frames +-------->+ Exponential backoff|  |
|  | Disk         |  fsync  | Atomic ack.state   |  Ack()  | + Full jitter      |  |
|  | Network      |         | Bounded MaxBytes   |         | 2xx/4xx/429/5xx    |  |
|  +------+-------+         +--------------------+         +---------+----------+  |
|         |                                                          |             |
|         v                                                          v             |
|  Isolated Registry (/metrics, /healthz)                 Prometheus Remote Write  |
|  + Optional pprof (/debug/pprof/)                                  |             |
+--------------------------------------------------------------------|-------------+
                                                                     |
                                                                     v
                                           PROMETHEUS ---> ALERTMANAGER ---> Slack
                                               ^
                                               |
                                            GRAFANA
```

| Package | Responsibility |
| :--- | :--- |
| [`cmd/agent`](cmd/agent) | CLI flag parsing (`-config`), signal-driven lifecycle (`SIGINT`/`SIGTERM`), collection loop, and delivery loop. |
| [`internal/collector`](internal/collector) | `gopsutil/v4` host collectors with UTC timestamps, `host` label, panic recovery, and per-collector error isolation. |
| [`internal/spool`](internal/spool) | Crash-safe segmented WAL (`seg-*.wal`), `ack.state` cursor, interrupted-tail truncation, corrupt-frame skipping, and oldest-segment eviction. |
| [`internal/sender`](internal/sender) | Prometheus Remote Write 1.0 encoder (`prompb.WriteRequest` + block Snappy) and HTTP client with `Retry-After`, backoff, and jitter. |
| [`internal/telemetry`](internal/telemetry) | Dedicated `prometheus.Registry` for agent metrics, `/healthz`, Go/process collectors, and isolated opt-in `pprof` server. |
| [`internal/config`](internal/config) | Layered config loader (`defaults` → optional YAML → environment overrides) with strict validation. |

---

## Quick Start

### Prerequisites

- **Go `1.26.10`+** (`go.mod`)
- **Docker / Docker Compose** *(optional, for the local Prometheus + Alertmanager + Grafana stack)*

### 1. Build & Run the Agent

<details open>
<summary><b>Linux / macOS (Make or Go)</b></summary>

```bash
# Build native binary or cross-compile static Linux amd64 binary
make build
make build-linux

# Run with defaults (collects every 10s, writes to ./data/spool)
make run
```

</details>

<details>
<summary><b>Windows PowerShell</b></summary>

```powershell
go build -o bin/pulse.exe ./cmd/agent
.\bin\pulse.exe
```

</details>

Pass an optional YAML config via `-config` (or `PULSE_CONFIG_FILE`), or override settings inline:

```bash
go run ./cmd/agent -config ./pulse.yaml
PULSE_COLLECTION_INTERVAL=2s PULSE_LOG_LEVEL=debug go run ./cmd/agent
```

---

## Configuration

Settings resolve in strict precedence order:

```text
Built-in Defaults  <  YAML File (-config or PULSE_CONFIG_FILE)  <  Environment Variables
```

Copy [`.env.example`](.env.example) to `.env` before starting Docker Compose or customizing environment variables:

```bash
cp .env.example .env
```

### Agent Options

| Environment Variable | YAML Key | Default | Description |
| :--- | :--- | :--- | :--- |
| `PULSE_CONFIG_FILE` | — | _(none)_ | Optional path to YAML config file (used when `-config` flag is omitted) |
| `PULSE_HOST_ID` | `host_id` | OS hostname | Value attached as the `host` label on every sample |
| `PULSE_COLLECTION_INTERVAL` | `collection_interval` | `10s` | Collection cadence (positive Go duration) |
| `PULSE_LOG_LEVEL` | `log_level` | `info` | Structured `slog` level: `debug`, `info`, `warn`/`warning`, `error` |
| `PULSE_INTERNAL_LISTEN_ADDR` | `internal_listen_addr` | `127.0.0.1:9108` | Local HTTP bind address for `/metrics` and `/healthz` |
| `PULSE_PPROF_LISTEN_ADDR` | `pprof_listen_addr` | _(disabled)_ | Optional opt-in `pprof` HTTP listen address (e.g. `127.0.0.1:6060`) |
| `PULSE_REMOTE_WRITE_URL` | `remote_write_url` | `http://localhost:9090/api/v1/write` | Prometheus Remote Write 1.0 `http`/`https` receiver URL |
| `PULSE_REMOTE_WRITE_TIMEOUT` | `remote_write_timeout` | `10s` | HTTP request timeout per Remote Write attempt |
| `PULSE_RETRY_INITIAL_BACKOFF` | `retry_initial_backoff` | `1s` | Initial retry backoff on `429`, `5xx`, or transport errors |
| `PULSE_RETRY_MAX_BACKOFF` | `retry_max_backoff` | `60s` | Maximum backoff ceiling (`>= retry_initial_backoff`) |
| `PULSE_RETRY_MAX_ATTEMPTS` | `retry_max_attempts` | `5` | Attempts per `Send` call before pausing (`0` = unlimited until shutdown) |
| `PULSE_SPOOL_DIR` | `spool_dir` | `./data/spool` | Directory holding `seg-*.wal` segments and `ack.state` |
| `PULSE_SPOOL_MAX_BYTES` | `spool_max_bytes` | `104857600` | Maximum spool disk footprint in bytes (`100 MiB`) |

<details>
<summary>Example YAML configuration (<code>pulse.yaml</code>)</summary>

```yaml
host_id: edge-node-01
collection_interval: 10s
log_level: info
internal_listen_addr: 127.0.0.1:9108
# pprof_listen_addr: 127.0.0.1:6060
remote_write_url: http://localhost:9090/api/v1/write
remote_write_timeout: 10s
retry_initial_backoff: 1s
retry_max_backoff: 60s
retry_max_attempts: 5
spool_dir: ./data/spool
spool_max_bytes: 104857600
```

</details>

---

## Metrics & Alerting

### Host Metrics (Remote Write)

All host samples include UTC millisecond timestamps and `host="<PULSE_HOST_ID>"`:

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `pulse_cpu_utilization_percent` | Gauge | `host` | Aggregate CPU utilization percentage |
| `pulse_memory_total_bytes` | Gauge | `host` | Total physical memory in bytes |
| `pulse_memory_used_bytes` | Gauge | `host` | Used physical memory in bytes |
| `pulse_memory_available_bytes` | Gauge | `host` | Available memory in bytes |
| `pulse_memory_utilization_percent` | Gauge | `host` | Percentage of memory used |
| `pulse_disk_total_bytes` | Gauge | `host`, `mountpoint`, `device` | Total filesystem capacity (`device` optional) |
| `pulse_disk_used_bytes` | Gauge | `host`, `mountpoint`, `device` | Used filesystem space |
| `pulse_disk_available_bytes` | Gauge | `host`, `mountpoint`, `device` | Available filesystem space |
| `pulse_disk_utilization_percent` | Gauge | `host`, `mountpoint`, `device` | Percentage of filesystem capacity used |
| `pulse_network_receive_bytes_total` | Counter | `host`, `interface` | Cumulative bytes received per interface |
| `pulse_network_transmit_bytes_total` | Counter | `host`, `interface` | Cumulative bytes transmitted per interface |

### Agent Self-Observability (`/metrics` & `/healthz`)

Served locally on `PULSE_INTERNAL_LISTEN_ADDR` alongside standard Go (`go_*`) and process (`process_*`) metrics:

| Metric | Type | Description |
| :--- | :--- | :--- |
| `pulse_agent_up` | Gauge | `1` while the agent loop is running, `0` on shutdown |
| `pulse_agent_heartbeat_timestamp_seconds` | Gauge | Unix timestamp (UTC) of the latest collection cycle |
| `pulse_agent_samples_collected_total` | Counter | Total samples returned by host collectors |
| `pulse_agent_samples_persisted_total` | Counter | Total samples durably written to the disk spool |
| `pulse_agent_samples_sent_total` | Counter | Total samples acknowledged by Remote Write (`2xx`) |
| `pulse_agent_samples_rejected_total` | Counter | Total samples permanently rejected (`4xx`, excluding `429`) |
| `pulse_agent_samples_dropped_total` | Counter | Total samples dropped from spool eviction or corruption |
| `pulse_agent_send_retries_total` | Counter | Transient Remote Write retry attempts |
| `pulse_agent_spool_bytes` | Gauge | Current bytes occupied on disk by spool segments |
| `pulse_agent_spool_max_bytes` | Gauge | Configured maximum spool capacity (`PULSE_SPOOL_MAX_BYTES`) |
| `pulse_agent_collector_failures_total` | Counter | Per-collector errors or recovered panics (`collector` label) |

### Alert Rules & Dashboard

- **Prometheus Alert Rules** ([`deploy/prometheus/alerts.yml`](deploy/prometheus/alerts.yml)):
  - `PulseAgentHeartbeatMissing` (`critical`): Heartbeat stale `> 60s` or `absent(pulse_agent_up)` for `1m`.
  - `PulseSamplesDropped` (`warning`): Spool sample drops detected over `5m` for `1m`.
  - `PulseExcessiveCollectionFailures` (`warning`): `>= 3` failures in `5m` for any collector sustained for `2m`.
  - `PulseSpoolApproachingCapacity` (`warning`): Spool utilization `> 80%` sustained for `2m`.
- **Alertmanager Routing** ([`deploy/alertmanager/alertmanager.yml`](deploy/alertmanager/alertmanager.yml)): Groups alerts (`group_wait: 30s`, `repeat_interval: 4h`) and delivers to Slack via `ALERTMANAGER_SLACK_WEBHOOK_URL`.
- **Grafana Dashboard** ([`deploy/grafana/dashboards/pulse-overview.json`](deploy/grafana/dashboards/pulse-overview.json)): Pre-provisioned overview of host telemetry, sample pipeline throughput, spool utilization, agent RSS, and CPU usage.
- **Runbook**: See [Alert Triage Runbook](docs/runbooks/alerts.md).

---

## Local Observability Stack & Outage Testing

1. Create `.env` from `.env.example` and configure `ALERTMANAGER_SLACK_WEBHOOK_URL` and `GF_SECURITY_ADMIN_PASSWORD`:

```bash
cp .env.example .env
```

2. Validate Prometheus configuration and alert rule unit tests:

```bash
make promtool-test
```

3. Start Prometheus (`:9090`), Alertmanager (`:9093`), and Grafana (`:3000`):

```bash
make infra-up
```

4. Run the automated outage-and-replay acceptance test (collects baseline, stops Prometheus, verifies disk buffering, restarts Prometheus, and queries TSDB ingestion):

```powershell
# Windows PowerShell
./scripts/acceptance-outage-test.ps1 -BaselineSeconds 30 -OutageSeconds 600 -RecoveryWaitSeconds 60
```

```bash
# Linux / macOS
./scripts/acceptance-outage-test.sh 30 600 60
```

> **Linux Docker note:** Prometheus scrapes Pulse via `host.docker.internal:9108`. On Docker Desktop (Windows/macOS), `127.0.0.1:9108` is reachable automatically. On native Linux Docker, bind `PULSE_INTERNAL_LISTEN_ADDR` to your Docker bridge IP (e.g., `172.17.0.1:9108`) rather than `0.0.0.0:9108` so `/metrics` stays off public interfaces.

---

## Development & Verification

```bash
make fmt        # Format Go sources with gofmt -s
make vet        # Run go vet ./...
make test       # Run unit & integration tests
make test-race  # Run tests with Go race detector (requires CGO)
make lint       # Run golangci-lint (configured in .golangci.yml)
make bench      # Run collector, sender, and spool benchmarks
```

To inspect CPU or heap profiles locally, enable `PULSE_PPROF_LISTEN_ADDR=127.0.0.1:6060`:

```bash
go tool pprof http://127.0.0.1:6060/debug/pprof/heap
go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30
```

---

## Repository Layout & Documentation

```text
pulse/
├── cmd/agent/              # CLI entrypoint, lifecycle orchestration, and integration tests
├── internal/
│   ├── collector/          # Sample model, CPU/Memory/Disk/Network collectors, benchmarks
│   ├── config/             # YAML + environment configuration loader and validation
│   ├── sender/             # Prometheus Remote Write 1.0 encoder, transport, retry/backoff
│   ├── spool/              # Dual-CRC32C segmented disk WAL, ack.state, eviction, benchmarks
│   └── telemetry/          # Isolated /metrics, /healthz, and opt-in pprof HTTP servers
├── deploy/                 # Docker Compose, Prometheus, Alertmanager, Grafana provisioning
├── docs/                   # Architecture, requirements, alert runbook, ADRs
├── scripts/                # Outage acceptance test scripts (PowerShell & Bash)
├── .github/workflows/      # CI: gofmt, go vet, -race tests, benchmarks, lint, promtool
├── .env.example            # Configuration template (no real secrets)
├── .golangci.yml           # golangci-lint v2 configuration
└── Makefile                # Build, test, benchmark, and infrastructure shortcuts
```

### Further Reading

- [Architecture Overview](docs/architecture.md)
- [Requirements Summary](docs/requirements.md)
- [Alert Runbook](docs/runbooks/alerts.md)
- [ADR 0001: Prometheus Remote Write 1.0 & At-Least-Once Delivery](docs/decisions/0001-remote-write-at-least-once.md)
- [ADR 0002: Segmented Disk Spool & Durability Guarantees](docs/decisions/0002-segmented-disk-spool.md)
- [ADR 0003: Self-Monitoring & Limitations](docs/decisions/0003-observability-and-self-monitoring-limits.md)
