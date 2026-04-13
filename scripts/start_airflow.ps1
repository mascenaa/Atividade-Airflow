$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
$folders = @("logs", "config", "plugins", "sql", "data", "dags", "tests")

foreach ($folder in $folders) {
    $path = Join-Path $projectRoot $folder
    if (-not (Test-Path $path)) {
        New-Item -ItemType Directory -Path $path | Out-Null
    }
}

Push-Location $projectRoot
try {
    docker compose up airflow-init
    docker compose up -d
    docker compose ps
}
finally {
    Pop-Location
}
