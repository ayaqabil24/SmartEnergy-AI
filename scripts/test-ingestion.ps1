param([switch]$SkipBuild)

$ErrorActionPreference = 'Stop'
$project = 'smartenergy-ai-test-' + [Guid]::NewGuid().ToString('N').Substring(0, 8)
$started = $false

function Invoke-Compose {
    & docker compose -p $project @args
    if ($LASTEXITCODE -ne 0) { throw "Échec de Docker Compose pour $project." }
}

function Get-StreamEvents {
    $lines = Invoke-Compose logs --no-color --no-log-prefix spark
    foreach ($line in $lines) {
        if ($line -match '^\{"project": "SmartEnergy AI", "event":') {
            $line | ConvertFrom-Json
        }
    }
}

function Wait-MicroBatches([int]$Expected) {
    $deadline = [DateTime]::UtcNow.AddSeconds(120)
    do {
        $events = @(Get-StreamEvents | Where-Object event -eq 'micro_batch')
        if ($events.Count -ge $Expected) { return $events }
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $deadline)
    throw "Délai dépassé. $($events.Count) micro-lots observés sur $Expected."
}

Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    Write-Host "SmartEnergy AI | Projet de test isolé $project"
    $platform = & docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -ne 0 -or $platform -ne 'linux') {
        throw 'Le serveur Docker Desktop Linux est requis.'
    }

    if (!$SkipBuild) { Invoke-Compose build spark }
    Invoke-Compose run --rm --no-deps spark python -m src.streaming.spark_job smoke
    $started = $true
    Invoke-Compose up -d --wait --wait-timeout 120 spark
    Invoke-Compose exec -T spark python -m src.streaming.replay --last 2
    $before = @(Wait-MicroBatches 2)
    if ($before.Count -ne 2) { throw 'Deux micro-lots attendus avant redémarrage.' }

    Invoke-Compose stop spark
    Invoke-Compose up -d --wait --wait-timeout 120 spark
    # Replay all names, including the first two. Their published paths stay intact.
    Invoke-Compose exec -T spark python -m src.streaming.replay
    $after = @(Wait-MicroBatches 5)
    Invoke-Compose stop spark

    $events = @(Get-StreamEvents)
    $after = @($events | Where-Object event -eq 'micro_batch')
    $runs = @($events | Where-Object event -eq 'stream_started')
    $after | ForEach-Object { $_ | ConvertTo-Json -Compress -Depth 8 }
    if ($runs.Count -ne 2 -or $runs[0].query_id -ne $runs[1].query_id -or
        $runs[0].run_id -eq $runs[1].run_id -or
        $after.Count -ne 5 -or @($after | Where-Object input_rows -ne 36).Count -ne 0 -or
        ($after.batch_id -join ',') -ne '0,1,2,3,4' -or
        @($after | Where-Object run_id -eq $runs[0].run_id).Count -ne 2 -or
        @($after | Where-Object run_id -eq $runs[1].run_id).Count -ne 3) {
        throw 'Les événements Spark ne confirment pas cinq lots et la reprise du checkpoint.'
    }

    Invoke-Compose run --rm --no-deps spark python -m src.streaming.spark_job verify
    Write-Host "SmartEnergy AI | Reprise et contrôle Parquet réussis. Volumes conservés : $project"
} finally {
    try {
        if ($started) {
            & docker compose -p $project stop spark
        }
    } finally {
        Pop-Location
    }
}
