$ErrorActionPreference = 'Stop'
$compose = Join-Path (Split-Path $PSScriptRoot -Parent) 'compose.yaml'
$compose = (Resolve-Path $compose).Path
$dockerCommand = Get-Command docker.exe -ErrorAction SilentlyContinue
$docker = if ($dockerCommand) {
    $dockerCommand.Source
} else {
    Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin\docker.exe'
}
if (-not (Test-Path $docker)) { throw 'Docker CLI was not found.' }

# Compose interpolates the native-PostgreSQL service even when only Kafka is selected.
# These inert values are used only to parse the Compose model; no database service is started.
$env:POSTGRES_DB = 'compose_interpolation_only'
$env:POSTGRES_USER = 'compose_interpolation_only'
$env:POSTGRES_PASSWORD = 'compose_interpolation_only'

$topics = @(
    @{ Name = 'finguard.events'; Partitions = '3' },
    @{ Name = 'finguard.integration.events'; Partitions = '3' }
)

foreach ($topic in $topics) {
    & $docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server 127.0.0.1:9092 --create --if-not-exists `
        --topic $topic.Name --partitions $topic.Partitions --replication-factor 1 `
        --config min.insync.replicas=1
    if ($LASTEXITCODE -ne 0) { throw "Topic creation failed for $($topic.Name)" }

    $description = & $docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server 127.0.0.1:9092 --describe --topic $topic.Name
    if ($LASTEXITCODE -ne 0) { throw "Topic verification failed for $($topic.Name)" }
    $description

    if (($description | Select-String 'PartitionCount: 3') -eq $null -or
        ($description | Select-String 'ReplicationFactor: 1') -eq $null) {
        throw "Existing topic $($topic.Name) has incompatible partition or replication metadata; no destructive change was attempted."
    }
}
