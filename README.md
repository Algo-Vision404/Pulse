# Pulse

**Pulse** is a lightweight, fault-tolerant Linux host observability agent written in Go. It collects system metrics, persists samples to a segmented disk spool before transmission, and delivers them to Prometheus using the **Prometheus Remote Write 1.0** protocol (Protobuf + Snappy).

> **Project Status:** Phase 6 (Observability Stack: Prometheus, Grafana, Alertmanager)

## Architecture

```text
 Linux Host
 +--------------------- PULSE AGENT ---------------------+
 | collectors --> disk spool --> sender                  |
 +-----------------------------------|-------------------+
                                     | Prometheus Remote Write 1.0
                                     v
                 PROMETHEUS ---> ALERTMANAGER ---> Notifications
                     ^
                     |
                  GRAFANA (queries Prometheus)
```

- **Collectors (`internal/collector`)**: Independent metric collectors using `gopsutil/v4`. A failure in one collector never halts other collectors.
- **Disk Spool (`internal/spool`)**: Segmented WAL (`seg-*.wal`) with dual-CRC32C framing, `fsync`-backed writes, atomic `ack.state` cursor, interrupted-tail truncation, corrupt-record recovery, and configurable disk cap (`PULSE_SPOOL_MAX_BYTES`) with oldest-segment eviction.
- **Remote Write Sender (`internal/sender`)**: Prometheus Remote Write 1.0 client (`prompb.WriteRequest`) with block Snappy compression, permanent 4xx rejection tracking, and jittered exponential backoff for 429/5xx/network errors.
- **Self-Observability (`internal/telemetry`)**: Isolated Prometheus registry exposed on `127.0.0.1:9108/metrics` (and `/healthz`) tracking collected/persisted/sent/rejected/dropped samples, retries, spool size, collector failures, heartbeat, and Go/process stats.
- **Configuration (`internal/config`)**: Environment-based configuration with sensible defaults.

## Current Capabilities (Phase 1–3)

- Structured logging via Go's standard `log/slog`.
- Graceful shutdown on `SIGINT` / `SIGTERM` using context cancellation.
- Concurrent, fault-isolated collector execution (`CollectAll` runs each collector in its own goroutine with panic recovery and independent error handling).
- Host metrics collected every 10 seconds (configurable) with `host` label and UTC timestamps:
  - **CPU**: `pulse_cpu_utilization_percent` (gauge)
  - **Memory**: `pulse_memory_total_bytes`, `pulse_memory_used_bytes`, `pulse_memory_available_bytes`, `pulse_memory_utilization_percent` (gauges)
  - **Disk** (per physical mountpoint): `pulse_disk_total_bytes`, `pulse_disk_used_bytes`, `pulse_disk_available_bytes`, `pulse_disk_utilization_percent` (gauges, labeled with `mountpoint` and `device`)
  - **Network** (per interface): `pulse_network_receive_bytes_total`, `pulse_network_transmit_bytes_total` (counters, labeled with `interface`)

## Quick Start

### Prerequisites

- Go 1.24+ (developed with Go 1.26)
- Git

### Configuration

Copy `.env.example` to `.env` (or export variables directly in your shell):

```bash
cp .env.example .env
```

Available settings in Phase 1–2:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PULSE_HOST_ID` | OS hostname | `host` label attached to every metric sample |
| `PULSE_COLLECTION_INTERVAL` | `10s` | Collection cadence |
| `PULSE_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` |

### Run the Agent

On Linux / macOS (with `make`):

```bash
make run
```

On Windows PowerShell or directly with `go`:

```powershell
go run ./cmd/agent
```

Optionally override settings inline:

```powershell
$env:PULSE_COLLECTION_INTERVAL="2s"; $env:PULSE_LOG_LEVEL="debug"; go run ./cmd/agent
```

### Run Tests

```bash
go test -v ./...
go vet ./...
```

With race detector (requires CGO; works out of the box on Linux/macOS and CI):

```bash
go test -race -count=1 ./...
```

### Local Observability Stack (Docker Compose)

1. Copy `.env.example` to `.env` and set your `ALERTMANAGER_SLACK_WEBHOOK_URL` and `GF_SECURITY_ADMIN_PASSWORD`:

```bash
cp .env.example .env
```

2. Validate Prometheus configuration and run alert rule unit tests:

```bash
docker run --rm --entrypoint promtool -v "$PWD/deploy/prometheus:/etc/prometheus:ro" prom/prometheus:v3.2.1 check config /etc/prometheus/prometheus.yml
docker run --rm --entrypoint promtool -v "$PWD/deploy/prometheus:/etc/prometheus:ro" prom/prometheus:v3.2.1 test rules /etc/prometheus/alerts_test.yml
```

3. Start Prometheus (`:9090`), Alertmanager (`:9093`), and Grafana (`:3000`):

```bash
docker compose --env-file .env -f deploy/compose.yaml up -d
```

4. Run Pulse on the host:

```bash
go run ./cmd/agent
```

> **Linux host note:** Prometheus scrapes Pulse via `host.docker.internal:9108`. On Docker Desktop (Windows/macOS), `127.0.0.1:9108` is reachable automatically. On native Linux Docker, set `PULSE_INTERNAL_LISTEN_ADDR` to your Docker bridge IP (e.g. `172.17.0.1:9108`) rather than `0.0.0.0:9108` to keep the endpoint private.

## Repository Structure

```text
pulse/
├── cmd/agent/              # Agent binary entrypoint
├── internal/
│   ├── collector/          # Metric sample model and host collectors
│   ├── config/             # Environment configuration loader
│   ├── sender/             # Prometheus Remote Write 1.0 sender (Phase 4)
│   └── spool/              # Persistent segmented disk spool (Phase 5)
├── deploy/                 # Docker Compose, Prometheus, Grafana, Alertmanager (Phase 6)
├── docs/                   # Architecture, requirements, runbooks, ADRs
├── .github/workflows/      # CI pipeline (go test, go vet, golangci-lint)
├── .env.example            # Configuration template (no real secrets)
├── Makefile                # Common build/test commands
└── README.md
```
