# Exercise only a disposable Compose project. Never touch the development volume.
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$project = 'taskflow-check-' + [guid]::NewGuid().ToString('N')
$compose = Join-Path $root 'docker-compose.yml'
$previousPort = $env:TASKFLOW_REDIS_PORT
$previousMemory = $env:TASKFLOW_REDIS_MAXMEMORY

function Invoke-TaskFlowCompose {
    & docker compose --project-name $project --file $compose @args
    if ($LASTEXITCODE -ne 0) {
        throw "Compose failed for $project ($LASTEXITCODE)"
    }
}

function Assert-RedisReply {
    param([string]$Expected, [string[]]$Command)
    $reply = Invoke-TaskFlowCompose exec -T redis redis-cli --raw @Command
    if (($reply -join "`n") -cne $Expected) {
        throw "Unexpected Redis reply to $Command in $project - $reply"
    }
}

try {
    $env:TASKFLOW_REDIS_PORT = '0'
    $env:TASKFLOW_REDIS_MAXMEMORY = '128mb'
    [xml]$pom = Get-Content -Raw (Join-Path $root 'pom.xml')
    $image = Invoke-TaskFlowCompose config --images
    if ($image -cne $pom.project.properties.'redis.image') {
        throw 'Redis image mismatch between Maven and Compose'
    }
    Invoke-TaskFlowCompose up --wait --wait-timeout 60 redis
    $binding = Invoke-TaskFlowCompose port redis 6379
    if ($binding -notmatch '^127\.0\.0\.1:[1-9][0-9]*$') {
        throw "Unexpected binding $binding"
    }
    Assert-RedisReply 'PONG' @('PING')
    Assert-RedisReply "appendonly`nyes" @('CONFIG', 'GET', 'appendonly')
    Assert-RedisReply "appendfsync`neverysec" @('CONFIG', 'GET', 'appendfsync')
    Assert-RedisReply "maxmemory-policy`nnoeviction" @('CONFIG', 'GET', 'maxmemory-policy')
    Assert-RedisReply "maxmemory`n134217728" @('CONFIG', 'GET', 'maxmemory')
    Assert-RedisReply 'OK' @('SET', 'taskflow:check', $project)
    Invoke-TaskFlowCompose up --force-recreate --wait --wait-timeout 60 redis
    Assert-RedisReply $project @('GET', 'taskflow:check')
    Write-Output "PASS Redis health, loopback binding, memory policy and persistence ($project)"
}
finally {
    $env:TASKFLOW_REDIS_PORT = $previousPort
    $env:TASKFLOW_REDIS_MAXMEMORY = $previousMemory
    Invoke-TaskFlowCompose down --volumes
}
