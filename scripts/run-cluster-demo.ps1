<#
    Two replicas, one shared database, one Redis: the control plane actually running.

    Starts H2 as a TCP server (the shared config_version table), a Redis container, a stub upstream, and two
    gateway JVMs on 18081 / 18082. Then it checks the three things that only a real multi-replica setup can
    show:

      1. a config version published on replica A reaches replica B through the Redis broadcast
      2. with Redis stopped, the reconciler still brings B up to date (the safety net under the broadcast)
      3. request counters are per replica — traffic to A does not move B's overview

    Ctrl+C stops everything. Docker Desktop must be running (the test needs `docker` on PATH).

    NOTE: this script is a demo, not a test — none of this runs in CI, because it needs two JVMs, a real
    Redis, and about a minute of wall clock.
#>
$ErrorActionPreference = 'Stop'
$env:JAVA_HOME = 'C:\Users\xly18\.jdks\ms-17.0.19'
$java = Join-Path $env:JAVA_HOME 'bin\java.exe'

$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo

$h2Jar = Get-ChildItem -Path (Join-Path $env:USERPROFILE '.m2'), 'D:\develop\apache-maven-3.9.12-bin\apache-maven-3.9.12\mvn_repo' `
    -Recurse -Filter 'h2-*.jar' -ErrorAction SilentlyContinue | Select-Object -First 1
if (-not $h2Jar) { throw 'h2 jar not found in the local maven repository' }

$token = 'cluster-admin-token'
$admin = @{ 'X-Admin-Token' = $token }
$h2Dir = Join-Path $env:TEMP 'modelgate-cluster-h2'
New-Item -ItemType Directory -Force -Path $h2Dir | Out-Null

Write-Host 'starting Redis ...'
docker run -d --rm --name mg-redis-cluster -p 6379:6379 redis:7-alpine | Out-Null
Start-Sleep -Seconds 2

Write-Host 'starting H2 TCP server on 9092 ...'
$h2 = Start-Process -FilePath $java -ArgumentList @(
    '-cp', $h2Jar.FullName, 'org.h2.tools.Server', '-tcp', '-tcpPort', '9092', '-tcpAllowOthers',
    '-ifNotExists', '-baseDir', $h2Dir) -PassThru -WindowStyle Hidden
Start-Sleep -Seconds 3

Write-Host 'starting stub upstream on 19999 ...'
$stub = Start-Process -FilePath $java -ArgumentList @(
    'scripts/loadtest/StubUpstream.java', '--port', '19999', '--threads', '50') -PassThru -WindowStyle Hidden
Start-Sleep -Seconds 4

& .\scripts\mvn.ps1 -q -pl modelgate-boot -am package '-DskipTests'
if ($LASTEXITCODE -ne 0) { throw 'mvn package failed' }

$jar = (Get-ChildItem -Path 'modelgate-boot\target' -Filter 'modelgate-boot-*.jar' |
    Where-Object { $_.Name -notmatch '\.original$' } | Select-Object -First 1).FullName

Write-Host 'starting replica A on 18081 and B on 18082 ...'
$a = Start-Process -FilePath $java -ArgumentList @('-jar', $jar, '--spring.profiles.active=cluster', '--server.port=18081') `
    -PassThru -WindowStyle Hidden
$b = Start-Process -FilePath $java -ArgumentList @('-jar', $jar, '--spring.profiles.active=cluster', '--server.port=18082') `
    -PassThru -WindowStyle Hidden

try {
    foreach ($port in 18081, 18082) {
        $up = $false
        for ($i = 0; $i -lt 40; $i++) {
            try {
                if ((Invoke-WebRequest -Uri "http://127.0.0.1:$port/v1/models" -UseBasicParsing -TimeoutSec 3).StatusCode -eq 200) {
                    $up = $true; break
                }
            } catch { Start-Sleep -Seconds 2 }
        }
        if (-not $up) { throw "replica on $port never came up" }
    }

    Write-Host ''
    Write-Host '--- 1. broadcast: publish on A, B must follow ---'
    $r = Invoke-WebRequest -Uri 'http://127.0.0.1:18081/admin/api/versions' -Method POST -Headers $admin `
        -ContentType 'application/json' -Body '{"description":"cluster demo"}' -UseBasicParsing
    Write-Host "A publish -> $($r.StatusCode) $($r.Content)"
    Start-Sleep -Seconds 2
    foreach ($port in 18081, 18082) {
        Write-Host ("{0} -> {1}" -f $port, (Invoke-WebRequest -Uri "http://127.0.0.1:$port/admin/api/applied-version" -Headers $admin -UseBasicParsing).Content)
    }

    Write-Host ''
    Write-Host '--- 2. reconciler: stop Redis, publish again, B must still converge ---'
    docker stop mg-redis-cluster | Out-Null
    Start-Sleep -Seconds 2
    $r = Invoke-WebRequest -Uri 'http://127.0.0.1:18081/admin/api/versions' -Method POST -Headers $admin `
        -ContentType 'application/json' -Body '{"description":"redis down"}' -UseBasicParsing
    Write-Host "A publish -> $($r.StatusCode) $($r.Content)"
    Start-Sleep -Seconds 8
    foreach ($port in 18081, 18082) {
        Write-Host ("{0} -> {1}" -f $port, (Invoke-WebRequest -Uri "http://127.0.0.1:$port/admin/api/applied-version" -Headers $admin -UseBasicParsing).Content)
    }

    Write-Host ''
    Write-Host '--- 3. per-replica counters: traffic to A must not move B ---'
    1..3 | ForEach-Object {
        Invoke-WebRequest -Uri 'http://127.0.0.1:18081/v1/chat/completions' -Method POST -ContentType 'application/json' `
            -Body '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}' -UseBasicParsing | Out-Null
    }
    Start-Sleep -Seconds 1
    foreach ($port in 18081, 18082) {
        $o = (Invoke-WebRequest -Uri "http://127.0.0.1:$port/admin/api/overview" -Headers $admin -UseBasicParsing).Content | ConvertFrom-Json
        Write-Host ("{0} -> requestCount={1} errorCount={2}" -f $port, $o.requestCount, $o.errorCount)
    }

    Write-Host ''
    Write-Host 'Ctrl+C to stop everything.'
    Wait-Process -Id $a.Id, $b.Id
} finally {
    foreach ($p in @($a, $b, $h2, $stub)) {
        if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
    }
    docker stop mg-redis-cluster 2>$null | Out-Null
}
