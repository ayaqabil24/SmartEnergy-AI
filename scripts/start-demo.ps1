param([string]$Project = 'smartenergy-ai-test-c742859b', [switch]$Streaming, [switch]$Build, [switch]$UsePackagedArtifacts)

$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
$oldGold = $env:SMARTENERGY_GOLD_SNAPSHOT
$oldMl = $env:SMARTENERGY_ML_SNAPSHOT
try {
    if ($UsePackagedArtifacts) {
        if (!$PSBoundParameters.ContainsKey("Project")) { $Project = "smartenergy-ai-depot" }
        if ($Project -notmatch '^smartenergy-ai-depot(?:-[a-z0-9]+)?$') { throw 'Choisir un projet de dépôt dédié.' }
        $manifest = Get-Content -LiteralPath 'artifacts/manifest.json' -Raw | ConvertFrom-Json
        $env:SMARTENERGY_GOLD_SNAPSHOT = $manifest.gold
        $env:SMARTENERGY_ML_SNAPSHOT = $manifest.ml
    }
    $services = @('dashboard')
    if ($Streaming) { $services += 'spark' }
    $options = if ($Build) { '--build' } else { '--no-build' }
    & docker compose -p $Project up -d $options --wait --wait-timeout 300 @services
    if ($LASTEXITCODE -ne 0) { throw 'Le démarrage Compose a échoué.' }
    & (Join-Path $PSScriptRoot 'check-health.ps1') -Project $Project
    exit $LASTEXITCODE
} catch {
    Write-Error -ErrorAction Continue $_
    exit 1
} finally {
    $env:SMARTENERGY_GOLD_SNAPSHOT = $oldGold
    $env:SMARTENERGY_ML_SNAPSHOT = $oldMl
    Pop-Location
}
