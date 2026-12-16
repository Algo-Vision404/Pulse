# Pulse

**Pulse** is a lightweight, fault-tolerant Linux host observability agent written in Go. It collects system metrics, persists samples to a segmented disk spool before transmission, and delivers them to Prometheus using the **Prometheus Remote Write 1.0** protocol (Protobuf + Snappy).

> **Project Status:** Phase 1 (Project Foundation) & Phase 2 (CPU Collection Vertical Slice)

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
- **Disk Spool (`internal/spool`)**: *(Upcoming — Phase 5)* Segmented write-ahead disk queue for crash-safe persistence and replay.
- **Remote Write Sender (`internal/sender`)**: *(Upcoming — Phase 4)* Prometheus Remote Write 1.0 client with Snappy compression and jittered exponential backoff.
- **Configuration (`internal/config`)**: Environment-based configuration with sensible defaults.

## Current Capabilities (Phase 1–2)

- Structured logging via Go's standard `log/slog`.
- Graceful shutdown on `SIGINT` / `SIGTERM` using context cancellation.
- CPU utilization collector (`pulse_cpu_utilization_percent`) using `github.com/shirou/gopsutil/v4/cpu`, sampled every 10 seconds (configurable) with `host` label and UTC timestamps.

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
