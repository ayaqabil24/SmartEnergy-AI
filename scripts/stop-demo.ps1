param([string]$Project = 'smartenergy-ai-test-c742859b')

$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    & docker compose -p $Project stop dashboard api spark
    if ($LASTEXITCODE -ne 0) { throw "L'arrêt Compose a échoué." }
    exit 0
} catch {
    Write-Error -ErrorAction Continue $_
    exit 1
} finally { Pop-Location }
