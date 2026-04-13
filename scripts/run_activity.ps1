$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
$dagId = "av02_ssa_stream_pipeline"
$logicalDate = "2026-04-13T00:00:00-03:00"

function Wait-ForApiServer {
    param (
        [int]$TimeoutSeconds = 300
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/monitor/health" -UseBasicParsing -TimeoutSec 5
            if ($response.StatusCode -eq 200) {
                return
            }
        }
        catch {
            Start-Sleep -Seconds 5
        }
    }

    throw "Airflow API nao ficou disponivel dentro do tempo esperado."
}

function Wait-ForDagRunSuccess {
    param (
        [string]$DagId,
        [string]$LogicalDate,
        [int]$TimeoutSeconds = 600
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $output = docker compose run --rm airflow-cli airflow dags state $DagId $LogicalDate
        $state = ($output | Select-Object -Last 1).Trim().ToLowerInvariant()

        if ($state -eq "success") {
            return
        }

        if ($state -in @("failed", "upstream_failed")) {
            throw "A DAG terminou com estado $state."
        }

        Start-Sleep -Seconds 10
    }

    throw "A DAG nao terminou dentro do tempo esperado."
}

Push-Location $projectRoot
try {
    Wait-ForApiServer
    docker compose run --rm airflow-cli airflow dags list
    docker compose run --rm airflow-cli airflow dags unpause $dagId
    docker compose run --rm airflow-cli airflow dags trigger $dagId --logical-date $logicalDate
    Wait-ForDagRunSuccess -DagId $dagId -LogicalDate $logicalDate
    docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM descartados;"
    Get-ChildItem (Join-Path $projectRoot "data") | Select-Object Name, Length, LastWriteTime
}
finally {
    Pop-Location
}
