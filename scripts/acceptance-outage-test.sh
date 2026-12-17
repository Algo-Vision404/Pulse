#!/usr/bin/env bash
set -euo pipefail

BASELINE_SECONDS="${1:-30}"
OUTAGE_SECONDS="${2:-600}"
RECOVERY_WAIT_SECONDS="${3:-60}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

SPOOL_DIR="$REPO_ROOT/data/acceptance-spool"
rm -rf "$SPOOL_DIR"
mkdir -p "$SPOOL_DIR"

echo "[1/8] Starting observability stack..."
docker compose --env-file .env -f deploy/compose.yaml up -d

echo "[2/8] Building and starting Pulse agent..."
go build -o bin/pulse ./cmd/agent

export PULSE_HOST_ID="pulse-acceptance-host"
export PULSE_COLLECTION_INTERVAL="10s"
export PULSE_SPOOL_DIR="$SPOOL_DIR"
export PULSE_SPOOL_MAX_BYTES="104857600"
export PULSE_REMOTE_WRITE_URL="http://localhost:9090/api/v1/write"
export PULSE_INTERNAL_LISTEN_ADDR="127.0.0.1:9108"
export PULSE_PPROF_LISTEN_ADDR="127.0.0.1:6060"
export PULSE_RETRY_INITIAL_BACKOFF="1s"
export PULSE_RETRY_MAX_BACKOFF="15s"
export PULSE_RETRY_MAX_ATTEMPTS="3"

START_TS="$(date -u +%s)"
./bin/pulse >"$REPO_ROOT/bin/acceptance-agent.log" 2>&1 &
AGENT_PID=$!
trap 'kill "$AGENT_PID" 2>/dev/null || true' EXIT

get_metric() {
  curl -sf http://127.0.0.1:9108/metrics | awk -v m="$1" '$1 == m { print $2; exit }'
}

echo "[3/8] Collecting baseline for ${BASELINE_SECONDS}s..."
sleep "$BASELINE_SECONDS"
echo "      Baseline persisted=$(get_metric pulse_agent_samples_persisted_total) sent=$(get_metric pulse_agent_samples_sent_total)"

echo "[4/8] Stopping Prometheus for ${OUTAGE_SECONDS}s..."
docker compose -f deploy/compose.yaml stop prometheus

elapsed=0
while [ "$elapsed" -lt "$OUTAGE_SECONDS" ]; do
  step=$(( OUTAGE_SECONDS - elapsed < 30 ? OUTAGE_SECONDS - elapsed : 30 ))
  sleep "$step"
  elapsed=$((elapsed + step))
  echo "      Outage +${elapsed}/${OUTAGE_SECONDS}s persisted=$(get_metric pulse_agent_samples_persisted_total) sent=$(get_metric pulse_agent_samples_sent_total) spool=$(get_metric pulse_agent_spool_bytes)"
done

echo "[5/8] Restarting Prometheus..."
docker compose -f deploy/compose.yaml start prometheus

echo "[6/8] Waiting up to ${RECOVERY_WAIT_SECONDS}s for replay..."
waited=0
while [ "$waited" -lt "$RECOVERY_WAIT_SECONDS" ]; do
  sleep 5
  waited=$((waited + 5))
  persisted="$(get_metric pulse_agent_samples_persisted_total)"
  sent="$(get_metric pulse_agent_samples_sent_total)"
  spool_bytes="$(get_metric pulse_agent_spool_bytes)"
  echo "      Replay +${waited}s persisted=$persisted sent=$sent spool=$spool_bytes"
done

END_TS="$(date -u +%s)"
echo "[7/8] Querying Prometheus API..."
curl -sf "http://localhost:9090/api/v1/query_range?query=pulse_cpu_utilization_percent%7Bhost%3D%22pulse-acceptance-host%22%7D&start=${START_TS}&end=${END_TS}&step=10s" | head -c 500
echo ""

echo "[8/8] Summary: collected=$(get_metric pulse_agent_samples_collected_total) persisted=$(get_metric pulse_agent_samples_persisted_total) sent=$(get_metric pulse_agent_samples_sent_total) rejected=$(get_metric pulse_agent_samples_rejected_total) dropped=$(get_metric pulse_agent_samples_dropped_total) retries=$(get_metric pulse_agent_send_retries_total)"
