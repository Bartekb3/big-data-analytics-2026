<#
.SYNOPSIS
    Starts the whole GameTrend Radar demo: Kafka, MongoDB and HDFS, the mock API, ingestion, speed and batch, the dashboard.

.DESCRIPTION
    Steps and settings: architecture/demo/DEMO.md. Settings come from .env (replay speed, REPLAY_A0, thresholds).
    The mock API, ingestion and the dashboard open in their own PowerShell windows (close a window to stop it);
    speed and batch run in Docker. Stop everything: close the three windows, then
    docker compose --profile spark down        (keeps the data)
    docker compose --profile spark down -v     (deletes all data)

.PARAMETER Backfill
    Start from zero: delete all Docker data (Kafka, MongoDB, checkpoints, HDFS with the Parquet master dataset), rebuild the Spark image if needed,
    fill MongoDB from the archive up to T0 (with the Roblox-Steam matches). Takes several minutes.
    Without it (default) the data already in Docker is used.

.EXAMPLE
    .\run_app.ps1
    .\run_app.ps1 -Backfill
#>
param([switch]$Backfill)

$ErrorActionPreference = "Stop"
$root = $PSScriptRoot
Set-Location $root

function Step($text) { Write-Host "`n== $text" -ForegroundColor Cyan }

function Invoke-Checked($what, [scriptblock]$command) {
    & $command
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit code $LASTEXITCODE)" }
}

function Assert-PortFree($port, $what) {
    $owners = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
        Select-Object -ExpandProperty OwningProcess -Unique
    if ($owners) {
        $list = ($owners | ForEach-Object {
            $p = Get-CimInstance Win32_Process -Filter "ProcessId=$_" -ErrorAction SilentlyContinue
            "  PID $_ : $($p.CommandLine)"
        }) -join "`n"
        throw "Port $port ($what) is already in use - an earlier run is still going:`n$list`n" +
              "Close its window or run: Stop-Process -Id <PID>, then start this script again."
    }
}

function Wait-Port($port, $what, $seconds = 120) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        $client = New-Object System.Net.Sockets.TcpClient
        try { $client.Connect("127.0.0.1", $port); return } catch { Start-Sleep -Seconds 1 } finally { $client.Close() }
    }
    throw "$what did not start listening on port $port within $seconds s; see its window."
}

function Start-Window($title, $command) {
    $script = "Set-Location '$root'; `$Host.UI.RawUI.WindowTitle = '$title'; $command"
    Start-Process powershell -ArgumentList "-NoExit", "-Command", $script | Out-Null
}

if (-not (Test-Path (Join-Path $root ".env"))) {
    throw ".env is missing: copy .env.example to .env and set the demo values (architecture/demo/DEMO.md)."
}

Step "Checking that no earlier run is still going"
Assert-PortFree 8080 "mock API"
Assert-PortFree 8501 "dashboard"

if ($Backfill) {
    Step "Removing all containers and data"
    Invoke-Checked "docker compose down -v" { docker compose --profile spark down -v }
    Step "Building the Spark image (fast when nothing changed)"
    Invoke-Checked "docker compose build" { docker compose --profile spark build }
}

Step "Starting Kafka, MongoDB and HDFS"
Invoke-Checked "docker compose up" { docker compose up -d }
Invoke-Checked "kafka-init / mongo-init" { docker compose wait kafka-init mongo-init }

if ($Backfill) {
    Step "Backfill from the archive up to T0, with matching (several minutes)"
    Invoke-Checked "backfill" { uv run --env-file .env python -m gametrend.demo backfill }
}

Step "Starting the mock API (own window)"
Start-Window "mock API" "uv run --env-file .env python -m gametrend.mockapi serve --data-dir ./gametrend-data"
Wait-Port 8080 "The mock API"

Step "Starting ingestion (own window)"
Start-Window "ingestion" "uv run --env-file .env python -m gametrend.ingestion run"

Step "Starting speed and batch"
Invoke-Checked "docker compose up speed batch" { docker compose --profile spark up -d speed batch }

Step "Starting the dashboard (own window)"
Start-Window "dashboard" "uv run --env-file .env --extra dashboard streamlit run src/gametrend/dashboard/app.py"
Wait-Port 8501 "The dashboard"

Write-Host "`nRunning. Dashboard: http://localhost:8501 (the data time on Health must move forward)." -ForegroundColor Green
Write-Host "Logs: docker compose logs -f speed   (or batch)"
Write-Host "Stop: close the mock API, ingestion and dashboard windows, then docker compose --profile spark down"
