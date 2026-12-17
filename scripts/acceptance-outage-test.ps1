param(
    [int]$BaselineSeconds = 30,
    [int]$OutageSeconds = 600,
    [int]$RecoveryWaitSeconds = 60
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot

$spoolDir = Join-Path $repoRoot "data\acceptance-spool"
Remove-Item -Recurse -Force $spoolDir -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force -Path $spoolDir | Out-Null

Write-Host "[1/8] Ensuring observability stack (Prometheus, Grafana, Alertmanager) is running..."
docker compose --env-file .env -f deploy/compose.yaml up -d | Out-Null

Write-Host "[2/8] Building and starting Pulse agent (spool=$spoolDir)..."
go build -o bin\pulse.exe .\cmd\agent
$env:PULSE_HOST_ID = "pulse-acceptance-host"
$env:PULSE_COLLECTION_INTERVAL = "10s"
$env:PULSE_SPOOL_DIR = $spoolDir
$env:PULSE_SPOOL_MAX_BYTES = "104857600"
$env:PULSE_REMOTE_WRITE_URL = "http://localhost:9090/api/v1/write"
$env:PULSE_INTERNAL_LISTEN_ADDR = "127.0.0.1:9108"
$env:PULSE_PPROF_LISTEN_ADDR = "127.0.0.1:6060"
$env:PULSE_RETRY_INITIAL_BACKOFF = "1s"
$env:PULSE_RETRY_MAX_BACKOFF = "15s"
$env:PULSE_RETRY_MAX_ATTEMPTS = "3"

$startTime = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$agentLog = Join-Path $repoRoot "bin\acceptance-agent.log"
$agentErrLog = Join-Path $repoRoot "bin\acceptance-agent.err.log"
$agentProc = Start-Process -FilePath .\bin\pulse.exe -NoNewWindow -PassThru -RedirectStandardOutput $agentLog -RedirectStandardError $agentErrLog

function Get-AgentMetricValue([string]$metricName) {
    $raw = (New-Object System.Net.WebClient).DownloadString("http://127.0.0.1:9108/metrics")
    foreach ($line in ($raw -split "`n")) {
        if ($line -match "^$metricName\s+([0-9eE\+\.-]+)$") {
            return [double]$Matches[1]
        }
    }
    return 0
}

try {
    Write-Host "[3/8] Collecting baseline metrics for ${BaselineSeconds}s..."
    Start-Sleep -Seconds $BaselineSeconds

    $preOutagePersisted = Get-AgentMetricValue "pulse_agent_samples_persisted_total"
    $preOutageSent = Get-AgentMetricValue "pulse_agent_samples_sent_total"
    Write-Host "      Baseline: persisted=$preOutagePersisted sent=$preOutageSent"

    Write-Host "[4/8] Stopping Prometheus for ${OutageSeconds}s..."
    docker compose -f deploy/compose.yaml stop prometheus | Out-Null

    $elapsed = 0
    while ($elapsed -lt $OutageSeconds) {
        $step = [Math]::Min(30, $OutageSeconds - $elapsed)
        Start-Sleep -Seconds $step
        $elapsed += $step
        $persisted = Get-AgentMetricValue "pulse_agent_samples_persisted_total"
        $sent = Get-AgentMetricValue "pulse_agent_samples_sent_total"
        $spoolBytes = Get-AgentMetricValue "pulse_agent_spool_bytes"
        $rssBytes = Get-AgentMetricValue "process_resident_memory_bytes"
        Write-Host ("      Outage +{0}s/{1}s: persisted={2} sent={3} spool_bytes={4} rss_mb={5:N2}" -f $elapsed, $OutageSeconds, $persisted, $sent, $spoolBytes, ($rssBytes / 1MB))
    }

    Write-Host "[5/8] Restarting Prometheus..."
    docker compose -f deploy/compose.yaml start prometheus | Out-Null

    Write-Host "[6/8] Waiting up to ${RecoveryWaitSeconds}s for buffered spool replay..."
    $waited = 0
    while ($waited -lt $RecoveryWaitSeconds) {
        Start-Sleep -Seconds 5
        $waited += 5
        $persisted = Get-AgentMetricValue "pulse_agent_samples_persisted_total"
        $sent = Get-AgentMetricValue "pulse_agent_samples_sent_total"
        $spoolBytes = Get-AgentMetricValue "pulse_agent_spool_bytes"
        Write-Host "      Replay +${waited}s: persisted=$persisted sent=$sent spool_bytes=$spoolBytes"
        if ($sent -ge $persisted -and $spoolBytes -lt 8192) {
            break
        }
    }

    $endTime = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    $finalCollected = Get-AgentMetricValue "pulse_agent_samples_collected_total"
    $finalPersisted = Get-AgentMetricValue "pulse_agent_samples_persisted_total"
    $finalSent = Get-AgentMetricValue "pulse_agent_samples_sent_total"
    $finalRejected = Get-AgentMetricValue "pulse_agent_samples_rejected_total"
    $finalDropped = Get-AgentMetricValue "pulse_agent_samples_dropped_total"
    $finalRetries = Get-AgentMetricValue "pulse_agent_send_retries_total"
    $finalRssMB = (Get-AgentMetricValue "process_resident_memory_bytes") / 1MB

    Write-Host "[7/8] Querying Prometheus for ingested CPU timestamps in window [$startTime, $endTime]..."
    $queryUrl = "http://localhost:9090/api/v1/query_range?query=pulse_cpu_utilization_percent%7Bhost%3D%22pulse-acceptance-host%22%7D&start=$startTime&end=$endTime&step=10s"
    $promJson = (New-Object System.Net.WebClient).DownloadString($queryUrl) | ConvertFrom-Json
    $ingestedPoints = 0
    if ($promJson.status -eq "success" -and $promJson.data.result.Count -gt 0) {
        $ingestedPoints = $promJson.data.result[0].values.Count
    }

    Write-Host "[8/8] === ACCEPTANCE TEST REPORT ==="
    Write-Host "  Collected samples : $finalCollected"
    Write-Host "  Persisted samples : $finalPersisted"
    Write-Host "  Sent samples      : $finalSent"
    Write-Host "  Rejected samples  : $finalRejected"
    Write-Host "  Dropped samples   : $finalDropped"
    Write-Host "  Send retries      : $finalRetries"
    Write-Host "  CPU range points  : $ingestedPoints"
    Write-Host ("  Agent RSS memory  : {0:N2} MB" -f $finalRssMB)
}
finally {
    if ($agentProc -and -not $agentProc.HasExited) {
        Stop-Process -Id $agentProc.Id -Force
    }
    Pop-Location
}
