# One command to bring the whole fraudstream pipeline up.
# Run from the streaming-ml folder:   .\start.ps1
# (Open Docker Desktop first and wait for "Engine running".)

$root = $PSScriptRoot
$activate = "$HOME\venvs\fraud311\Scripts\Activate.ps1"

Write-Host "1/4 Starting containers (Kafka, Redis, Flink)..." -ForegroundColor Cyan
docker compose -f "$root\docker-compose.yml" up -d
if ($LASTEXITCODE -ne 0) {
    Write-Host "Docker failed. Is Docker Desktop open and showing 'Engine running'?" -ForegroundColor Red
    exit 1
}

# Topics already exist after the first run; this only matters on a fresh Kafka.
docker exec redpanda rpk topic create transactions labels user_features -p 3 2>&1 | Out-Null

Write-Host "2/4 Waiting for Flink to answer on port 8081..." -ForegroundColor Cyan
$jobs = $null
for ($i = 0; $i -lt 60; $i++) {
    try { $jobs = Invoke-RestMethod "http://localhost:8081/jobs/overview" -TimeoutSec 2; break }
    catch { Start-Sleep -Seconds 2 }
}
if ($null -eq $jobs) {
    Write-Host "Flink did not start. Check: docker compose logs jobmanager --tail 30" -ForegroundColor Red
    exit 1
}

$running = @($jobs.jobs | Where-Object { $_.state -eq "RUNNING" })
if ($running.Count -eq 0) {
    Write-Host "3/4 Submitting the Flink feature job..." -ForegroundColor Cyan
    docker exec flink-jobmanager ./bin/sql-client.sh -f /opt/sql/features.sql | Select-String "Job ID|ERROR"
} else {
    Write-Host "3/4 Flink feature job already running" -ForegroundColor Green
}

Write-Host "4/4 Opening producer, Feast sink, API, trainer and dashboard..." -ForegroundColor Cyan
$tabs = @(
    @{ title = "producer";   dir = $root;                  cmd = "python producer\producer.py" },
    @{ title = "feast-sink"; dir = "$root\feature_repo";   cmd = "python push_sink.py" },
    @{ title = "api";        dir = "$root\api";            cmd = "uvicorn app:app --port 8000" },
    @{ title = "trainer";    dir = "$root\trainer";        cmd = "python trainer.py" },
    @{ title = "dashboard";  dir = "$root\dashboard";      cmd = "streamlit run app.py" }
)
$hasWt = [bool](Get-Command wt -ErrorAction SilentlyContinue)
foreach ($t in $tabs) {
    $script = "& '$activate'`nSet-Location '$($t.dir)'`n$($t.cmd)"
    # Encoded so Windows Terminal doesn't misread characters inside the command.
    $enc = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($script))
    if ($hasWt) {
        wt -w 0 new-tab --title $t.title powershell -NoExit -EncodedCommand $enc
    } else {
        Start-Process powershell -ArgumentList "-NoExit", "-EncodedCommand", $enc
    }
    Start-Sleep -Seconds 1
}

Write-Host ""
Write-Host "All up. Check:" -ForegroundColor Green
Write-Host "  Kafka console  http://localhost:8080"
Write-Host "  Flink          http://localhost:8081"
Write-Host "  API docs       http://localhost:8000/docs"
Write-Host "  Dashboard      http://localhost:8501"
Write-Host "To stop: Ctrl+C in each tab, then  docker compose stop"
