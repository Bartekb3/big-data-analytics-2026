<#
.SYNOPSIS
    Stops the whole GameTrend Radar demo started by run_app.ps1.

.DESCRIPTION
    Closes the mock API, ingestion and dashboard windows (with their uv/python child processes),
    then stops the Docker containers (Kafka, MongoDB, HDFS, speed, batch).
    By default the data in Docker is kept, so the next .\run_app.ps1 continues from it.

.PARAMETER DeleteData
    Also delete all Docker data (Kafka, MongoDB, checkpoints, HDFS with the Parquet master dataset): docker compose down -v.
    The next start then needs .\run_app.ps1 -Backfill.

.EXAMPLE
    .\stop_app.ps1
    .\stop_app.ps1 -DeleteData
#>
param([switch]$DeleteData)

$ErrorActionPreference = "Stop"
$root = $PSScriptRoot
Set-Location $root

function Step($text) { Write-Host "`n== $text" -ForegroundColor Cyan }

function Invoke-Checked($what, [scriptblock]$command) {
    & $command
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit code $LASTEXITCODE)" }
}

function Stop-Tree($processId) {
    Get-CimInstance Win32_Process -Filter "ParentProcessId=$processId" -ErrorAction SilentlyContinue |
        ForEach-Object { Stop-Tree $_.ProcessId }
    Stop-Process -Id $processId -Force -ErrorAction SilentlyContinue
}

function Stop-Component($what, $pattern) {
    $all = Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
        Where-Object { $_.ProcessId -ne $PID -and $_.CommandLine -and $_.CommandLine -like "*$pattern*" }
    if (-not $all) {
        Write-Host "  $what : not running"
        return
    }
    # Stop only the outermost matches (the window); Stop-Tree takes their children with them.
    $ids = @($all | ForEach-Object { $_.ProcessId })
    $roots = $all | Where-Object { $ids -notcontains $_.ParentProcessId }
    foreach ($p in $roots) {
        Stop-Tree $p.ProcessId
        Write-Host "  $what : stopped (PID $($p.ProcessId))"
    }
}

# Ingestion first, so it does not log errors about the mock API going away.
Step "Stopping ingestion, the mock API and the dashboard"
Stop-Component "ingestion" "gametrend.ingestion run"
Stop-Component "mock API" "gametrend.mockapi serve"
Stop-Component "dashboard" "streamlit run src/gametrend/dashboard/app.py"

if ($DeleteData) {
    Step "Stopping containers and deleting all data"
    Invoke-Checked "docker compose down -v" { docker compose --profile spark down -v }
    Write-Host "`nStopped, data deleted. Next start: .\run_app.ps1 -Backfill" -ForegroundColor Green
} else {
    Step "Stopping containers (data is kept)"
    Invoke-Checked "docker compose down" { docker compose --profile spark down }
    Write-Host "`nStopped, data kept. Next start: .\run_app.ps1" -ForegroundColor Green
}
