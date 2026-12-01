<#
.SYNOPSIS
  Creates a PostgreSQL dump, restores it into a unique isolated database, and verifies
  recovery using controlled events before and after the dump.

.EXAMPLE
  ./scripts/resilience/backup-restore.ps1 -AcknowledgeStaging -ApiKey $env:API_KEY

This drill writes two probe events and must only be run against disposable staging.
#>
param(
  [string]$BaseUrl = "http://localhost:8080",
  [string]$ApiKey = $env:API_KEY,
  [string]$ProjectName,
  [string]$OutputDirectory = (Join-Path $env:TEMP "analytics-backup-restore"),
  [int]$ProbeTimeoutSeconds = 90,
  [switch]$AcknowledgeStaging,
  [switch]$KeepRestoreDatabase
)

$ErrorActionPreference = "Stop"
if (-not $AcknowledgeStaging) {
  throw "Este simulacro escribe eventos de prueba. Confirma que el destino es staging con -AcknowledgeStaging."
}
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
  throw "docker no encontrado en el PATH"
}
if ($ProbeTimeoutSeconds -lt 1) {
  throw "ProbeTimeoutSeconds debe ser mayor que cero"
}

function Invoke-Compose {
  param([string[]]$ComposeArgs)

  $fullArgs = @()
  if ($ProjectName) {
    $fullArgs += @("-p", $ProjectName)
  }
  $fullArgs += $ComposeArgs
  $previousPreference = $ErrorActionPreference
  try {
    $ErrorActionPreference = "Continue"
    $output = & docker compose @fullArgs 2>&1
    $exitCode = $LASTEXITCODE
  }
  finally {
    $ErrorActionPreference = $previousPreference
  }
  if ($exitCode -ne 0) {
    throw "docker compose $($ComposeArgs -join ' ') falló (código $exitCode): $($output -join ' ')"
  }
  return (($output | ForEach-Object { "$_" }) -join "`n").Trim()
}

function Send-Probe {
  param(
    [string]$RunId,
    [string]$Phase
  )

  $eventId = "restore-$Phase-$RunId"
  $timestamp = [DateTimeOffset]::UtcNow
  $body = @{
    id = $eventId
    event_type = "backup_restore_drill"
    user_id = "backup-restore"
    timestamp = $timestamp.ToString("o")
    payload = @{ drill_id = $RunId; phase = $Phase }
  } | ConvertTo-Json -Depth 5 -Compress
  $headers = @{}
  if ($ApiKey) {
    $headers["X-API-Key"] = $ApiKey
  }

  $response = Invoke-WebRequest -UseBasicParsing -Uri "$($BaseUrl.TrimEnd('/'))/api/events" `
    -Method Post -ContentType "application/json" -Headers $headers -Body $body -TimeoutSec 15
  if ($response.StatusCode -ne 202) {
    throw "La API rechazó el probe '$Phase' con HTTP $($response.StatusCode)"
  }
  return [pscustomobject]@{ EventId = $eventId; SubmittedAt = $timestamp }
}

function Get-EventCount {
  param([string]$Database, [string]$EventId)

  $query = "SELECT count(*) FROM events WHERE event_id = '$EventId';"
  $result = Invoke-Compose -ComposeArgs @(
    "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", $Database, "-At", "-c", $query
  )
  return [long]::Parse($result.Trim(), [Globalization.CultureInfo]::InvariantCulture)
}

function Wait-EventPersisted {
  param([string]$EventId)

  $deadline = [DateTimeOffset]::UtcNow.AddSeconds($ProbeTimeoutSeconds)
  while ([DateTimeOffset]::UtcNow -lt $deadline) {
    if ((Get-EventCount -Database "analytics" -EventId $EventId) -eq 1) {
      return
    }
    Start-Sleep -Seconds 1
  }
  throw "El evento de prueba '$EventId' no llegó a PostgreSQL en $ProbeTimeoutSeconds segundos"
}

function Get-DbState {
  param([string]$Database)

  $query = "SELECT (SELECT count(*)::text FROM events) || '|' || COALESCE((SELECT max(id)::text FROM events), '0') || '|' || COALESCE((SELECT EXTRACT(EPOCH FROM max(created_at))::bigint::text FROM events), '0') || '|' || (SELECT count(*)::text FROM schema_migrations);"
  $result = Invoke-Compose -ComposeArgs @(
    "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", $Database, "-At", "-c", $query
  )
  $parts = $result.Trim() -split '\|'
  if ($parts.Count -ne 4) {
    throw "PostgreSQL devolvió un estado inesperado para la base '$Database': $result"
  }
  return [pscustomobject]@{
    EventCount = [long]::Parse($parts[0], [Globalization.CultureInfo]::InvariantCulture)
    MaxId = [long]::Parse($parts[1], [Globalization.CultureInfo]::InvariantCulture)
    LatestEventEpoch = [long]::Parse($parts[2], [Globalization.CultureInfo]::InvariantCulture)
    MigrationCount = [long]::Parse($parts[3], [Globalization.CultureInfo]::InvariantCulture)
  }
}

function Get-EventEpoch {
  param([string]$Database, [string]$EventId)

  $query = "SELECT COALESCE(EXTRACT(EPOCH FROM max(created_at))::text, '') FROM events WHERE event_id = '$EventId';"
  $result = Invoke-Compose -ComposeArgs @(
    "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", $Database, "-At", "-c", $query
  )
  if (-not $result.Trim()) {
    throw "No se encontró el evento testigo '$EventId' en '$Database'"
  }
  return [double]::Parse($result.Trim(), [Globalization.CultureInfo]::InvariantCulture)
}

$runId = [Guid]::NewGuid().ToString("N").Substring(0, 12)
$restoreDatabase = "analytics_restore_$runId"
$containerDumpPath = "/tmp/analytics-restore-$runId.dump"
$containerRestorePath = "/tmp/analytics-restore-input-$runId.dump"
$dumpPath = Join-Path $OutputDirectory "analytics-$runId.dump"
$reportPath = Join-Path $OutputDirectory "analytics-$runId-report.json"
$restoreCreated = $false

New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
$postgresContainer = Invoke-Compose -ComposeArgs @("ps", "-q", "postgres")
if (-not $postgresContainer.Trim()) {
  throw "El servicio Compose 'postgres' no está en ejecución"
}

try {
  $beforeProbe = Send-Probe -RunId $runId -Phase "before"
  Wait-EventPersisted -EventId $beforeProbe.EventId

  $backupStartedAt = [DateTimeOffset]::UtcNow
  Invoke-Compose -ComposeArgs @(
    "exec", "-T", "postgres", "pg_dump", "-U", "postgres", "-d", "analytics", "-Fc", "-f", $containerDumpPath
  ) | Out-Null
  $backupCompletedAt = [DateTimeOffset]::UtcNow
  Invoke-Compose -ComposeArgs @("cp", "postgres:$containerDumpPath", $dumpPath) | Out-Null
  if (-not (Test-Path $dumpPath) -or (Get-Item $dumpPath).Length -eq 0) {
    throw "El archivo de backup no existe o está vacío: $dumpPath"
  }

  $afterProbe = Send-Probe -RunId $runId -Phase "after"
  Wait-EventPersisted -EventId $afterProbe.EventId
  $sourceState = Get-DbState -Database "analytics"
  $postProbeEpoch = Get-EventEpoch -Database "analytics" -EventId $afterProbe.EventId

  $restoreStartedAt = [DateTimeOffset]::UtcNow
  Invoke-Compose -ComposeArgs @("cp", $dumpPath, "postgres:$containerRestorePath") | Out-Null
  Invoke-Compose -ComposeArgs @("exec", "-T", "postgres", "createdb", "-U", "postgres", $restoreDatabase) | Out-Null
  $restoreCreated = $true
  Invoke-Compose -ComposeArgs @(
    "exec", "-T", "postgres", "pg_restore", "-U", "postgres", "-d", $restoreDatabase,
    "--no-owner", "--exit-on-error", $containerRestorePath
  ) | Out-Null

  $restoredState = Get-DbState -Database $restoreDatabase
  $beforeProbeCount = Get-EventCount -Database $restoreDatabase -EventId $beforeProbe.EventId
  $afterProbeCount = Get-EventCount -Database $restoreDatabase -EventId $afterProbe.EventId
  if ($beforeProbeCount -ne 1 -or $afterProbeCount -ne 0) {
    throw "La verificación de probes falló: antes=$beforeProbeCount, después=$afterProbeCount"
  }
  if ($restoredState.MigrationCount -lt 1 -or $restoredState.MigrationCount -ne $sourceState.MigrationCount) {
    throw "Las migraciones restauradas no coinciden con el origen: restore=$($restoredState.MigrationCount), source=$($sourceState.MigrationCount)"
  }

  $beforeProbeEpoch = Get-EventEpoch -Database $restoreDatabase -EventId $beforeProbe.EventId
  $observedRpoSeconds = [Math]::Round([Math]::Max(0.0, $postProbeEpoch - $beforeProbeEpoch), 3)
  $lostEvents = $sourceState.EventCount - $restoredState.EventCount
  if ($lostEvents -ne 1) {
    throw "Se esperaba perder solo el probe posterior al backup; diferencia de filas=$lostEvents (source=$($sourceState.EventCount), restored=$($restoredState.EventCount)). Ejecuta el simulacro sin tráfico ajeno a los probes."
  }

  $verificationCompletedAt = [DateTimeOffset]::UtcNow
  $rtoSeconds = [Math]::Round(($verificationCompletedAt - $restoreStartedAt).TotalSeconds, 3)
  $report = [ordered]@{
    drill_id = $runId
    scope = "Docker Compose staging drill; no demuestra failover ni HA de produccion"
    verified = $true
    backup_path = [IO.Path]::GetFullPath($dumpPath)
    backup_started_at_utc = $backupStartedAt.ToString("o")
    backup_completed_at_utc = $backupCompletedAt.ToString("o")
    rpo = [ordered]@{
      observed_seconds_between_recovered_and_lost_probe = $observedRpoSeconds
      source_events_missing_from_restore = $lostEvents
      recovered_probe_id = $beforeProbe.EventId
      missing_post_backup_probe_id = $afterProbe.EventId
    }
    rto = [ordered]@{
      database_restore_and_verification_seconds = $rtoSeconds
      restore_started_at_utc = $restoreStartedAt.ToString("o")
      verification_completed_at_utc = $verificationCompletedAt.ToString("o")
    }
    source = $sourceState
    restored = $restoredState
  }
  $report | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 -Path $reportPath

  Write-Host "Backup verificado: $dumpPath"
  Write-Host "Informe: $reportPath"
  Write-Host "RPO observado (ventana entre probes): $observedRpoSeconds s; eventos no restaurados: $lostEvents"
  Write-Host "RTO medido (restore + verificación PostgreSQL): $rtoSeconds s"
}
finally {
  if ($restoreCreated -and -not $KeepRestoreDatabase) {
    Invoke-Compose -ComposeArgs @("exec", "-T", "postgres", "dropdb", "-U", "postgres", "--if-exists", $restoreDatabase) | Out-Null
  }
  Invoke-Compose -ComposeArgs @("exec", "-T", "postgres", "rm", "-f", $containerDumpPath, $containerRestorePath) | Out-Null
}
