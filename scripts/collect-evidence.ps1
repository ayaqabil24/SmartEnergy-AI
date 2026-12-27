param([string]$Project = 'smartenergy-ai-test-c742859b', [string]$OutputDirectory)

$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    if (!$OutputDirectory) { $OutputDirectory = Join-Path 'docs' ('evidence-' + (Get-Date -Format 'yyyyMMdd-HHmmssfff')) }
    New-Item -ItemType Directory -Path $OutputDirectory | Out-Null
    $address = & docker compose -p $Project port api 8000
    if ($LASTEXITCODE -ne 0 -or !$address) { throw 'Port API indisponible.' }
    foreach ($route in @('overview','quality','streaming/status','ml/metrics','ml/clusters')) {
        $body = Invoke-RestMethod -TimeoutSec 25 "http://$address/api/v1/$route"
        ConvertTo-Json -InputObject $body -Depth 30 | Set-Content (Join-Path $OutputDirectory (($route -replace '/','-') + '.json')) -Encoding utf8
    }
    & docker compose -p $Project ps -a | Set-Content (Join-Path $OutputDirectory 'services.log') -Encoding utf8
    if ($LASTEXITCODE -ne 0) { throw "Impossible de capturer l'état Docker." }
    & docker compose -p $Project logs --no-color | Set-Content (Join-Path $OutputDirectory 'compose.log') -Encoding utf8
    if ($LASTEXITCODE -ne 0) { throw 'Impossible de capturer les journaux Docker.' }
    "Preuves enregistrées dans $OutputDirectory"
    exit 0
} catch {
    Write-Error -ErrorAction Continue $_
    exit 1
} finally { Pop-Location }
