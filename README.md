# Pulse

**Pulse** is a lightweight, fault-tolerant Linux host observability agent written in Go. It collects system metrics, persists samples to a segmented disk spool before transmission, and delivers them to Prometheus using the **Prometheus Remote Write 1.0** protocol (Protobuf + Snappy).

> **Project Status:** Phase 7 Complete (Verification, Benchmarks, Profiling & Hardening)

## Architecture

```text
 Linux Host
 +--------------------- PULSE AGENT ---------------------+
 | collectors --> disk spool --> sender                  |
 |     \-> /metrics, /healthz (127.0.0.1:9108)           |
 |     \-> /debug/pprof/ (optional opt-in)               |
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
- **Remote Write Sender (`internal/sender`)**: Prometheus Remote Write 1.0 client (`prompb.WriteRequest`) with block Snappy compression, permanent `4xx` rejection tracking, and jittered exponential backoff for `429`/`5xx`/network errors.
- **Self-Observability & Profiling (`internal/telemetry`)**: Isolated Prometheus registry exposed on `127.0.0.1:9108/metrics` (and `/healthz`) tracking collected/persisted/sent/rejected/dropped samples, retries, spool size, collector failures, heartbeat, and Go/process stats, plus an opt-in `pprof` server (`PULSE_PPROF_LISTEN_ADDR`).
- **Configuration (`internal/config`)**: Optional YAML configuration (`-config` or `PULSE_CONFIG_FILE`) with environment variable overrides and strict validation.

## Metrics & Alerts

### Host Metrics

Collected every `10s` (configurable) with a `host` label and UTC timestamps:

- **CPU**: `pulse_cpu_utilization_percent` (gauge)
- **Memory**: `pulse_memory_total_bytes`, `pulse_memory_used_bytes`, `pulse_memory_available_bytes`, `pulse_memory_utilization_percent` (gauges)
- **Disk** (per physical mountpoint): `pulse_disk_total_bytes`, `pulse_disk_used_bytes`, `pulse_disk_available_bytes`, `pulse_disk_utilization_percent` (gauges, labeled with `mountpoint` and optional `device`)
- **Network** (per interface): `pulse_network_receive_bytes_total`, `pulse_network_transmit_bytes_total` (counters, labeled with `interface`)

### Agent Self-Observability (`/metrics` & `/healthz`)

Exposed locally on `PULSE_INTERNAL_LISTEN_ADDR` (`127.0.0.1:9108` by default), alongside standard Go (`go_*`) and process (`process_*`) collectors:

- `pulse_agent_up` (gauge): `1` while running, `0` on shutdown
- `pulse_agent_heartbeat_timestamp_seconds` (gauge): Unix timestamp of last collection heartbeat
- `pulse_agent_samples_collected_total` (counter): Samples gathered by host collectors
- `pulse_agent_samples_persisted_total` (counter): Samples durably written to the disk spool
- `pulse_agent_samples_sent_total` (counter): Samples acknowledged by Remote Write (`2xx`)
- `pulse_agent_samples_rejected_total` (counter): Samples permanently rejected (`4xx`, except `429`)
- `pulse_agent_samples_dropped_total` (counter): Samples dropped due to spool capacity limits or corruption
- `pulse_agent_send_retries_total` (counter): Transient Remote Write retry attempts
- `pulse_agent_spool_bytes` / `pulse_agent_spool_max_bytes` (gauges): Current vs. configured max spool bytes
- `pulse_agent_collector_failures_total{collector}` (counter): Per-collector errors or recovered panics

### Alerting & Grafana

- **Alert Rules** (`deploy/prometheus/alerts.yml`, tested in `deploy/prometheus/alerts_test.yml`): `PulseAgentHeartbeatMissing`, `PulseSamplesDropped`, `PulseExcessiveCollectionFailures`, and `PulseSpoolApproachingCapacity` (routed to Alertmanager in `deploy/alertmanager/alertmanager.yml`).
- **Grafana Dashboard**: Provisioned automatically at `deploy/grafana/dashboards/pulse-overview.json`.
- **Runbook**: See [docs/runbooks/alerts.md](docs/runbooks/alerts.md) for triage steps.

## Capabilities

- Structured logging via Go's standard `log/slog`.
- Graceful shutdown on `SIGINT` / `SIGTERM` using context cancellation.
- Concurrent, fault-isolated collector execution (`CollectAll` runs each collector in its own goroutine with panic recovery and independent error handling).

## Quick Start

### Prerequisites

- Go 1.24+ (developed with Go 1.26)
- Git
- Docker / Docker Compose (optional, for the local Prometheus + Alertmanager + Grafana stack)

### Configuration

Copy `.env.example` to `.env` (or export variables directly in your shell):

```bash
cp .env.example .env
```

You can also pass a YAML file via `-config /path/to/pulse.yaml` or `PULSE_CONFIG_FILE`; environment variables always override YAML values.

<details>
<summary>Example YAML configuration</summary>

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

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PULSE_HOST_ID` | OS hostname | `host` label attached to every metric sample |
| `PULSE_COLLECTION_INTERVAL` | `10s` | Collection cadence |
| `PULSE_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` |
| `PULSE_INTERNAL_LISTEN_ADDR` | `127.0.0.1:9108` | Local HTTP address for `/metrics` and `/healthz` |
| `PULSE_PPROF_LISTEN_ADDR` | _(disabled)_ | Optional `pprof` HTTP listen address (e.g. `127.0.0.1:6060`) |
| `PULSE_REMOTE_WRITE_URL` | `http://localhost:9090/api/v1/write` | Prometheus Remote Write 1.0 endpoint |
| `PULSE_REMOTE_WRITE_TIMEOUT` | `10s` | HTTP request timeout per Remote Write attempt |
| `PULSE_SPOOL_DIR` | `./data/spool` | Directory for segmented WAL files and `ack.state` |
| `PULSE_SPOOL_MAX_BYTES` | `104857600` | Maximum spool disk footprint in bytes (`100 MiB`) |
| `PULSE_RETRY_INITIAL_BACKOFF` | `1s` | Initial retry backoff for transient send errors |
| `PULSE_RETRY_MAX_BACKOFF` | `60s` | Maximum retry backoff cap |
| `PULSE_RETRY_MAX_ATTEMPTS` | `5` | Max attempts per send call before pausing (`0` = unlimited until shutdown) |

### Build & Run the Agent

On Linux / macOS (with `make`):

```bash
make build       # builds ./bin/pulse
make build-linux # cross-compiles ./bin/pulse-linux-amd64
make run
```

On Windows PowerShell or directly with `go`:

```powershell
go build -o bin/pulse.exe ./cmd/agent
go run ./cmd/agent
```

Optionally pass `-config` or override settings inline:

```powershell
go run ./cmd/agent -config ./pulse.yaml
$env:PULSE_COLLECTION_INTERVAL="2s"; $env:PULSE_LOG_LEVEL="debug"; go run ./cmd/agent
```

### Run Tests, Vet & Benchmarks

```bash
go test -v ./...
go vet ./...
go test -run '^$' -bench . -benchmem ./internal/collector ./internal/sender ./internal/spool
```

With race detector (requires CGO; works out of the box on Linux/macOS and CI):

```bash
go test -race -count=1 ./...
```

To profile CPU or heap allocations locally, set `PULSE_PPROF_LISTEN_ADDR=127.0.0.1:6060` and inspect with `go tool pprof`:

```bash
go tool pprof http://127.0.0.1:6060/debug/pprof/heap
go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30
```

### Local Observability Stack & Outage Acceptance Test

1. Copy `.env.example` to `.env` and set `ALERTMANAGER_SLACK_WEBHOOK_URL` and `GF_SECURITY_ADMIN_PASSWORD`:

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

5. Or run the automated outage/replay acceptance test (stops Prometheus during collection, verifies spool buffering, restarts Prometheus, and checks TSDB ingestion):

```powershell
./scripts/acceptance-outage-test.ps1 -BaselineSeconds 30 -OutageSeconds 600 -RecoveryWaitSeconds 60
```

```bash
./scripts/acceptance-outage-test.sh 30 600 60
```

> **Linux host note:** Prometheus scrapes Pulse via `host.docker.internal:9108`. On Docker Desktop (Windows/macOS), `127.0.0.1:9108` is reachable automatically. On native Linux Docker, set `PULSE_INTERNAL_LISTEN_ADDR` to your Docker bridge IP (e.g. `172.17.0.1:9108`) rather than `0.0.0.0:9108` to keep the endpoint private.

## Repository Structure

```text
pulse/
├── cmd/agent/              # Agent binary entrypoint, unit tests, and integration tests
├── internal/
│   ├── collector/          # Metric sample model, host collectors, and benchmarks
│   ├── config/             # YAML & environment configuration loader
│   ├── sender/             # Prometheus Remote Write 1.0 sender and benchmarks
│   ├── spool/              # Persistent segmented disk spool and benchmarks
│   └── telemetry/          # Self-observability /metrics, /healthz, and opt-in pprof server
├── deploy/                 # Docker Compose, Prometheus, Grafana, Alertmanager
├── docs/                   # Architecture, requirements, runbooks, ADRs
├── scripts/                # Outage acceptance test scripts (PowerShell & Bash)
├── .github/workflows/      # CI pipeline (go test, go vet, golangci-lint)
├── .env.example            # Configuration template (no real secrets)
├── Makefile                # Common build/test/benchmark commands
└── README.md
```

## Documentation

- [Architecture Overview](docs/architecture.md)
- [Requirements Summary](docs/requirements.md)
- [Alert Runbook](docs/runbooks/alerts.md)
- [ADR 0001: Remote Write & At-Least-Once Delivery](docs/decisions/0001-remote-write-at-least-once.md)
- [ADR 0002: Segmented Disk Spool](docs/decisions/0002-segmented-disk-spool.md)
- [ADR 0003: Self-Monitoring & Limitations](docs/decisions/0003-observability-and-self-monitoring-limits.md)
