# Run after the A/B experiment has finished. No existing containers are recreated.
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
if (!(Test-Path -LiteralPath "mysql-exporter.cnf" -PathType Leaf)) {
    throw "Create monitoring/mysql-exporter.cnf locally as described in README.md"
}
$mqJson = docker inspect --format '{{json .NetworkSettings.Networks}}' ve-mq
if ($LASTEXITCODE -ne 0) { throw "ve-mq not available" }
$dbJson = docker inspect --format '{{json .NetworkSettings.Networks}}' ve-mysql
if ($LASTEXITCODE -ne 0) { throw "ve-mysql not available" }
$mqNetworks = @((ConvertFrom-Json $mqJson).PSObject.Properties.Name)
$dbNetworks = @((ConvertFrom-Json $dbJson).PSObject.Properties.Name)
$shared = @($mqNetworks | Where-Object { $_ -in $dbNetworks })
if ($env:VE_DOCKER_NETWORK) {
    if ($env:VE_DOCKER_NETWORK -notin $shared) {
        throw "VE_DOCKER_NETWORK is not shared by ve-mq and ve-mysql"
    }
} else {
    if ($shared.Count -ne 1) {
        throw "Cannot uniquely determine shared network; set VE_DOCKER_NETWORK explicitly"
    }
    $env:VE_DOCKER_NETWORK = $shared[0]
}
docker exec ve-mq rabbitmq-plugins enable rabbitmq_prometheus
if ($LASTEXITCODE -ne 0) { throw "Could not enable RabbitMQ metrics" }
docker compose -p ve-observability -f compose.yml config --quiet
if ($LASTEXITCODE -ne 0) { throw "Invalid monitoring Compose config" }
docker compose -p ve-observability -f compose.yml up -d
if ($LASTEXITCODE -ne 0) { throw "Monitoring startup failed" }
Write-Host "Prometheus /targets and Grafana must be checked; container startup alone is not validation."
