param(
    [string]$Source = (Join-Path $env:USERPROFILE 'Downloads\indicateurs-sectoriels-energie-et-eau.xlsx'),
    [int]$ApiPort = 18000,
    [int]$DashboardPort = 18501,
    [string]$PlaywrightHome = (Join-Path ([IO.Path]::GetTempPath()) 'smartenergy-playwright-1-52'),
    [ValidatePattern('^smartenergy-ai-e2e-[a-f0-9]{8}$')][string]$ResumeProject
)

$ErrorActionPreference = 'Stop'
$Project = if ($ResumeProject) { $ResumeProject } else { 'smartenergy-ai-e2e-' + [Guid]::NewGuid().ToString('N').Substring(0, 8) }
$ExpectedHash = '4C8B7AF3B7AD3B582FAF8C67C75A238ADEA8F393EBB95431B3A94A59BA412BE2'
Push-Location (Split-Path $PSScriptRoot -Parent)
$Proof = Join-Path (Get-Location) 'docs/resultats-etape-8.jsonl'
$Logs = Join-Path (Get-Location) "docs/e2e/$Project"
$previous = @()
if ($ResumeProject) {
    $previous = @(Get-Content -LiteralPath $Proof | ConvertFrom-Json | Where-Object project -eq $Project)
    $snapshot = $previous | Where-Object event -eq snapshots | Select-Object -Last 1
    if (!$snapshot -or !(Test-Path (Join-Path $Logs 'prepared/manifest.json'))) {
        Pop-Location
        throw 'La reprise exige les snapshots et la préparation validés dans le journal du projet isolé.'
    }
    $env:SMARTENERGY_GOLD_SNAPSHOT = $snapshot.gold
    $env:SMARTENERGY_ML_SNAPSHOT = $snapshot.ml
} else { New-Item -ItemType Directory -Path $Logs | Out-Null }
$env:SMARTENERGY_PREPARED_DIR = Join-Path $Logs 'prepared'
$env:SMARTENERGY_API_PORT = "$ApiPort"
$env:SMARTENERGY_DASHBOARD_PORT = "$DashboardPort"
$script:current = 'initialisation'
$script:results = @()

function Record($event, $values) {
    $data = [ordered]@{project=$Project; event=$event; utc=[DateTime]::UtcNow.ToString('o')}
    foreach ($key in $values.Keys) { $data[$key] = $values[$key] }
    $data | ConvertTo-Json -Depth 40 -Compress | Add-Content -LiteralPath $Proof -Encoding utf8
}
function Native([string]$command, [string[]]$arguments) {
    $out = @(& $command @arguments)
    if ($LASTEXITCODE -ne 0) {
        $out | Write-Host
        throw "$command a renvoyé le code $LASTEXITCODE."
    }
    return $out
}
function Dc { Native docker (@('compose','-p',$Project) + $args) }
function Require($test, $message) { if (!$test) { throw $message } }
function Phase([string]$name, [scriptblock]$action) {
    if ($previous | Where-Object { $_.event -eq 'check' -and $_.name -eq $name -and $_.status -eq 'passed' }) {
        Write-Host "Déjà validé $name"
        return
    }
    $script:current = $name
    $watch = [Diagnostics.Stopwatch]::StartNew()
    & $action
    $watch.Stop()
    $script:results += 'passed'
    Record 'check' @{name=$name;status='passed';seconds=[math]::Round($watch.Elapsed.TotalSeconds, 4)}
    Write-Host "OK $name ($($watch.Elapsed.TotalSeconds.ToString('F2')) s)"
}
function Events([string[]]$lines) {
    foreach ($line in $lines) { if ($line -match '^\{') { $line | ConvertFrom-Json } }
}
function Capture($name, [string[]]$lines) {
    $lines | Set-Content -LiteralPath (Join-Path $Logs "$name.log") -Encoding utf8
}
function SparkEvents { Events @(Dc logs --no-color --no-log-prefix spark) }
function AwaitBatches([int]$count) {
    $limit = [DateTime]::UtcNow.AddSeconds(120)
    do {
        $batches = @(SparkEvents | Where-Object event -eq micro_batch)
        if ($batches.Count -ge $count) { return $batches }
        Start-Sleep -Seconds 1
    } while ([DateTime]::UtcNow -lt $limit)
    throw "Micro-lots observés : $($batches.Count), attendus : $count."
}
function RunService($service, [string[]]$command) {
    Dc run --rm --no-deps $service @command
}
function Http($route) { Invoke-RestMethod -TimeoutSec 25 -Uri "http://127.0.0.1:$ApiPort$route" }
function Compare-ResultRows($actual, $reference, [string]$key) {
    $values = @($reference | Where-Object name -eq $key)[0].rows
    $rows = @($actual | Where-Object name -eq $key)[0].rows
    Require ($values.Count -eq $rows.Count) "Nombre de lignes divergent : $key"
    for ($i=0; $i -lt $values.Count; $i++) {
        foreach ($field in $values[$i].PSObject.Properties.Name) {
            if ($field -eq 'gold_snapshot') { continue }
            $a = $rows[$i].$field; $b = $values[$i].$field
            if ($a -is [double] -and $b -is [double]) {
                Require ([math]::Abs($a-$b) -le 1e-8) "Valeur divergente : $key/$field"
            } else {
                Require ((ConvertTo-Json -InputObject $a -Compress -Depth 20) -ceq (ConvertTo-Json -InputObject $b -Compress -Depth 20)) "Valeur divergente : $key/$field"
            }
        }
    }
}
function Unavailable($setting, $code) {
    $container = "$Project-$code"
    Dc run --rm -d --no-deps --name $container -e "$setting=$('7'*64)" api | Out-Null
    try {
        $out = Native docker @('exec',$container,'python','-m','app.api.test_http','--unavailable',$code)
        Capture $code $out
    } finally { Native docker @('stop',$container) | Out-Null }
}

if ($ResumeProject) { Record 'run_resumed' @{api_port=$ApiPort;dashboard_port=$DashboardPort} }
else { Record 'run_started' @{logs=$Logs;api_port=$ApiPort;dashboard_port=$DashboardPort} }
try {
    if ($ResumeProject) {
        Require ((Get-FileHash -LiteralPath $Source).Hash -eq $ExpectedHash) 'SHA-256 de la source divergent à la reprise.'
        foreach ($volume in 'inbox','checkpoints','parquet','medallion','ml_artifacts') {
            Native docker @('volume','inspect',"${Project}_$volume") | Out-Null
        }
    } else {
    Phase 'source_sha256' { Require ((Get-FileHash -LiteralPath $Source).Hash -eq $ExpectedHash) 'SHA-256 de la source divergent.' }
    Phase 'preparation' { Capture 'preparation' (Native python @('-B','src/collection/prepare.py','--source',$Source,'--output',$env:SMARTENERGY_PREPARED_DIR)) }
    Phase 'images_et_configuration' { Dc --profile dashboard --profile medallion --profile ml config --quiet; Dc build spark api dashboard | Out-Host }
    Phase 'spark_pret' { Dc up -d --wait --wait-timeout 150 spark | Out-Host }
    Phase 'ingestion_et_reprises' {
        $ingestion = [Diagnostics.Stopwatch]::StartNew()
        Dc exec -T spark python -m src.streaming.replay --last 2 --interval 2 | Out-Host
        AwaitBatches 2 | Out-Null
        Dc restart spark | Out-Host
        Dc up -d --wait --wait-timeout 120 spark | Out-Host
        Dc exec -T spark python -m src.streaming.replay --last 3 --interval 0 | Out-Host
        AwaitBatches 3 | Out-Null
        $id=(Dc ps -q spark).Trim()
        Native docker @('kill','--signal','KILL',$id) | Out-Host
        $exitInfo=Native docker @('inspect','--format','{{.State.ExitCode}}',$id)
        Require ($exitInfo -eq '137') 'SIGKILL non confirmé par Docker.'
        Dc up -d --wait --wait-timeout 120 spark | Out-Host
        Dc exec -T spark python -m src.streaming.replay --interval 2 | Out-Host
        $batches=@(AwaitBatches 5)
        $ingestion.Stop()
        $starts=@(SparkEvents | Where-Object event -eq stream_started)
        Require ($batches.Count -eq 5 -and ($batches.batch_id -join ',') -eq '0,1,2,3,4' -and @($batches | Where-Object input_rows -ne 36).Count -eq 0) 'Micro-lots inattendus.'
        Require ($starts.Count -eq 3 -and @($starts.query_id | Sort-Object -Unique).Count -eq 1 -and @($starts.run_id | Sort-Object -Unique).Count -eq 3) 'Reprise du checkpoint non confirmée.'
        Record 'stream_metrics' @{elapsed_seconds=$ingestion.Elapsed.TotalSeconds;kill_exit_code=137;starts=$starts;batches=$batches}
        Dc stop spark | Out-Host
    }
    Phase 'bronze' { Capture 'bronze' (RunService spark @('python','-m','src.streaming.spark_job','verify')) }
    $goldLines = @()
    Phase 'silver_gold' {
        $script:goldLines=@(RunService transformations @('python','-m','src.transformations.medallion'))
        Capture 'medallion' $goldLines
        $events=@(Events $goldLines)
        $snapshot=@($events | Where-Object event -eq snapshot_verified)[0]
        Require ($snapshot.tables -eq 12 -and !$snapshot.reused) 'Nouveau snapshot Gold absent.'
        $env:SMARTENERGY_GOLD_SNAPSHOT=($snapshot.path -split '/')[-1]
        $reference=@(Get-Content docs/resultats-etape-4.jsonl | ForEach-Object { $_ | ConvertFrom-Json })
        foreach($table in @($events | Where-Object event -eq sql_result)) { Compare-ResultRows $events $reference $table.name }
    }
    Phase 'medallion_idempotent' {
        $out=@(RunService transformations @('python','-m','src.transformations.medallion'))
        Capture 'medallion-reprise' $out
        Require (@(Events $out | Where-Object event -eq snapshot_verified)[0].reused) 'Snapshot Gold non réutilisé.'
    }
    $argument=@('--gold-snapshot',$env:SMARTENERGY_GOLD_SNAPSHOT)
    Phase 'grille_ml' { Capture 'experiences' (RunService ml (@('python','-m','src.ml.experiment')+$argument)) }
    Phase 'modele_ml' {
        $out=@(RunService ml (@('python','-m','src.ml.publish')+$argument))
        Capture 'publication' $out
        $events=@(Events $out)
        $published=@($events | Where-Object event -eq ml_snapshot_verified)[0]
        Require ($published.assignments -eq 20 -and $published.clusters -eq 3 -and $published.pipeline_reloaded) 'Publication ML invalide.'
        $env:SMARTENERGY_ML_SNAPSHOT=($published.path -split '/')[-1]
        $reference=@(Get-Content docs/resultats-etape-5-publication.jsonl | ForEach-Object { $_ | ConvertFrom-Json })
        foreach($table in @($events | Where-Object event -eq ml_gold_result)) { Compare-ResultRows $events $reference $table.name }
        Record 'ml_fit' @{measure=@($events | Where-Object event -eq ml_fit_timing)[0]}
    }
    Phase 'ml_idempotent' {
        $out=@(RunService ml (@('python','-m','src.ml.publish')+$argument)); Capture 'publication-reprise' $out
        Require (@(Events $out | Where-Object event -eq ml_snapshot_verified)[0].reused) 'Snapshot ML non réutilisé.'
    }
    Record 'snapshots' @{gold=$env:SMARTENERGY_GOLD_SNAPSHOT;ml=$env:SMARTENERGY_ML_SNAPSHOT}
    }
    if ($ResumeProject) {
        if ($previous | Where-Object { $_.name -eq 'streamlit_demarrage' -and $_.status -eq 'passed' }) {
            Dc up -d --wait --wait-timeout 150 dashboard | Out-Host
        } elseif ($previous | Where-Object { $_.name -eq 'fastapi_demarrage' -and $_.status -eq 'passed' }) {
            Dc up -d --wait --wait-timeout 150 api | Out-Host
        }
    }
    Phase 'fastapi_demarrage' { Dc up -d --wait --wait-timeout 150 api | Out-Host }
    Phase 'streamlit_demarrage' { Dc up -d --wait --wait-timeout 150 dashboard | Out-Host }
    Phase 'api_http' { Capture 'api-http' (Dc exec -T api python -m app.api.test_http) }
    Phase 'dashboard_apptest' { Capture 'dashboard-apptest' (Dc exec -T dashboard python test_app.py) }
    Phase 'backend_indisponible' {
        Dc stop api | Out-Host
        try { Capture 'dashboard-indisponible' (Dc exec -T dashboard python test_app.py --unavailable) }
        finally { Dc up -d --wait --wait-timeout 150 api | Out-Host }
    }
    Phase 'fastapi_redemarrage' {
        Dc restart api | Out-Host
        Dc up -d --wait --wait-timeout 150 api | Out-Host
        Capture 'api-reprise' (Dc exec -T api python -m app.api.test_http)
    }
    Phase 'streamlit_redemarrage' {
        Dc restart dashboard | Out-Host
        Dc up -d --wait --wait-timeout 150 dashboard | Out-Host
        Capture 'dashboard-reprise' (Dc exec -T dashboard python test_app.py)
    }
    Phase 'modele_absent' { Unavailable 'SMARTENERGY_ML_SNAPSHOT' 'model_unavailable' }
    Phase 'snapshot_absent' { Unavailable 'SMARTENERGY_GOLD_SNAPSHOT' 'snapshot_unavailable' }
    if (Test-Path (Join-Path $PlaywrightHome 'node_modules/playwright/package.json')) {
        Phase 'chromium_csv_et_simulation' {
            $env:NODE_PATH=Join-Path $PlaywrightHome 'node_modules'
            $env:PLAYWRIGHT_BROWSERS_PATH=Join-Path $PlaywrightHome 'browsers'
            $env:DASHBOARD_URL="http://127.0.0.1:$DashboardPort"
            $env:SCREENSHOT_DIR=Join-Path $Logs 'screenshots'
            Capture 'playwright' (Native node @('scripts/test-dashboard-browser.cjs'))
        }
    } else {
        $script:results += 'skipped'
        Record 'check' @{name='chromium_csv_et_simulation';status='skipped';reason='Playwright local absent'}
    }
    Phase 'mesures' {
        $latencies=@()
        foreach ($route in @('/api/v1/overview','/api/v1/energy/consumption','/api/v1/dams/history','/api/v1/quality','/api/v1/ml/classify')) {
            for ($i=1;$i -le 5;$i++) {
                $timer=[Diagnostics.Stopwatch]::StartNew()
                if ($route -like '*/classify') { Invoke-RestMethod -TimeoutSec 25 -Method Post -ContentType 'application/json' -Body '{"fill_pct":50}' -Uri "http://127.0.0.1:$ApiPort$route" | Out-Null }
                else { Http $route | Out-Null }
                $latencies+=@{route=$route;sample=$i;milliseconds=[math]::Round($timer.Elapsed.TotalMilliseconds,2)}
            }
        }
        $ids=@(Dc ps -q api dashboard)
        $stats=@(Events (Native docker (@('stats','--no-stream','--format','{{json .}}')+$ids)))
        $sizes=@(Native docker @('image','inspect','--format','{{.Size}}','smartenergy-ai-spark:4.0.1','smartenergy-ai-api:1.0.0','smartenergy-ai-dashboard:1.0.0'))
        $disk=@(RunService transformations @('du','-sk','/data/parquet','/data/medallion')) + @(RunService ml @('du','-sk','/data/ml')) + @(RunService spark @('du','-sk','/data/checkpoints','/data/inbox'))
        Record 'performance' @{warm_http=$latencies;container_stats=$stats;image_bytes=@{spark=[long]$sizes[0];api=[long]$sizes[1];dashboard=[long]$sizes[2]};volume_kib=$disk}
    }
    Phase 'source_inchangee' { Require ((Get-FileHash -LiteralPath $Source).Hash -eq $ExpectedHash) 'Le classeur original a changé.' }
} catch {
    $script:results += 'failed'
    Record 'check' @{name=$script:current;status='failed';message=$_.Exception.Message}
    Write-Error -ErrorAction Continue $_
} finally {
    & docker compose -p $Project logs --no-color 2>&1 | Set-Content (Join-Path $Logs 'compose.log') -Encoding utf8
    if ($LASTEXITCODE -ne 0) {
        $script:results += 'failed'
        Record 'check' @{name='capture_journaux';status='failed';message="Docker Compose n'a pas livré les journaux."}
    }
    & docker compose -p $Project stop spark api dashboard 2>&1 | Set-Content (Join-Path $Logs 'stop.log') -Encoding utf8
    if ($LASTEXITCODE -ne 0) {
        $script:results += 'failed'
        Record 'check' @{name='arret_isole';status='failed';message="Docker Compose n'a pas confirmé l'arrêt des services."}
    }
    $checks = @(Get-Content -LiteralPath $Proof | ConvertFrom-Json | Where-Object { $_.project -eq $Project -and $_.event -eq 'check' })
    $latest = @($checks | Group-Object name | ForEach-Object { $_.Group[-1] })
    Record 'run_finished' @{passed=@($latest | Where-Object status -eq passed).Count;failed=@($latest | Where-Object status -eq failed).Count;skipped=@($latest | Where-Object status -eq skipped).Count;attempts=$checks.Count}
    Pop-Location
}
if ($results -contains 'failed') { exit 1 }
exit 0
