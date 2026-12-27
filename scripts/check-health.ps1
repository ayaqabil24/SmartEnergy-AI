param([string]$Project = 'smartenergy-ai-test-c742859b')

$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    $api = (& docker compose -p $Project port api 8000)
    if ($LASTEXITCODE -ne 0 -or !$api) { throw 'Port API indisponible.' }
    $dash = (& docker compose -p $Project port dashboard 8501)
    if ($LASTEXITCODE -ne 0 -or !$dash) { throw 'Port Streamlit indisponible.' }
    $ready = Invoke-RestMethod -TimeoutSec 10 -Uri "http://$api/ready"
    if ($ready.status -ne 'ready') { throw 'FastAPI, Spark ou le modèle est indisponible.' }
    $health = Invoke-WebRequest -UseBasicParsing -TimeoutSec 10 -Uri "http://$dash/_stcore/health"
    if ($health.StatusCode -ne 200) { throw 'Streamlit est indisponible.' }
    & docker compose -p $Project ps -a
    if ($LASTEXITCODE -ne 0) { throw "Impossible de lire l'état des conteneurs." }
    "Dashboard  http://$dash"
    "FastAPI    http://$api/docs"
    "Monitoring http://$api/api/v1/streaming/status"
    exit 0
} catch {
    Write-Error -ErrorAction Continue $_
    exit 1
} finally { Pop-Location }
