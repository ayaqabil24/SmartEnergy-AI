param(
    [ValidatePattern('^smartenergy-ai-depot(?:-[a-z0-9]+)?$')][string]$Project = 'smartenergy-ai-depot',
    [switch]$SkipBuild, [switch]$Start
)

$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    $directory = (Resolve-Path -LiteralPath 'artifacts').Path
    $manifest = Get-Content -LiteralPath (Join-Path $directory 'manifest.json') -Raw | ConvertFrom-Json
    $volumes = @('inbox', 'checkpoints', 'parquet', 'medallion', 'ml_artifacts')
    foreach ($name in $volumes) {
        $archive = Join-Path $directory "$name.tar.gz"
        if ((Get-FileHash -LiteralPath $archive).Hash -ne $manifest.archives.$name) {
            throw "Empreinte d'archive divergente : $name."
        }
    }
    $existing = @(docker volume ls --format '{{.Name}}')
    if ($LASTEXITCODE -ne 0) { throw 'Le moteur Docker Desktop est inaccessible.' }
    foreach ($name in $volumes) {
        if ($existing -contains "${Project}_$name") {
            throw "Volume existant : ${Project}_$name. Choisir un nouveau nom de projet pour restaurer."
        }
    }

    if (!$SkipBuild) {
        docker compose -p $Project build spark
        if ($LASTEXITCODE -ne 0) { throw "Impossible de construire l'image de restauration." }
    }
    foreach ($name in $volumes) {
        $target = "${Project}_$name"
        docker volume create --label "com.docker.compose.project=$Project" --label "com.docker.compose.volume=$name" $target | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Création du volume impossible : $target." }
        docker run --rm --network none --mount "type=volume,source=$target,target=/restore" `
            --mount "type=bind,source=$directory,target=/archives,readonly" smartenergy-ai-spark:4.0.1 `
            tar -xzf "/archives/$name.tar.gz" -C /restore
        if ($LASTEXITCODE -ne 0) { throw "Restauration incomplète : $target. Les volumes créés sont conservés." }
        Write-Host "Restauré $target"
    }
    if ($Start) {
        & (Join-Path $PSScriptRoot 'start-demo.ps1') -Project $Project -UsePackagedArtifacts -Build:(!$SkipBuild)
        if ($LASTEXITCODE -ne 0) { throw 'Restauration effectuée, démarrage de la démonstration en échec.' }
    }
    exit 0
} catch {
    Write-Error -ErrorAction Continue $_
    exit 1
} finally { Pop-Location }
