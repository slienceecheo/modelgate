<#
    Demo of the governance chain against live processes.

    Starts a working upstream on 19999 and points the "live" instance at it; the "dead" instance points at
    19998, where nothing listens. Both instances sit behind the same model alias, so the first few requests are
    split between them — until the dead one's failure rate trips its breaker, after which every request goes to
    the live instance.

    Profile "smoke" (port 18080, circuit-min-requests 6). Ctrl+C stops both.
#>
$ErrorActionPreference = 'Stop'
$env:JAVA_HOME = 'C:\Users\xly18\.jdks\ms-17.0.19'

$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo

$python = Get-Command python -ErrorAction SilentlyContinue
if (-not $python) {
    throw 'python is required on PATH to run the throwaway upstream'
}

Write-Host 'starting throwaway upstream on 127.0.0.1:19999 (19998 stays dead on purpose) ...'
$upstream = Start-Process -FilePath $python.Source `
    -ArgumentList (Join-Path $repo 'scripts\fake-upstream.py'), '19999' `
    -PassThru -WindowStyle Hidden

try {
    Start-Sleep -Seconds 2

    & mvn -q -pl modelgate-boot -am package '-DskipTests'
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    $jar = Get-ChildItem -Path 'modelgate-boot\target' -Filter 'modelgate-boot-*.jar' |
        Where-Object { $_.Name -notmatch '\.original$' } |
        Select-Object -First 1

    Write-Host ''
    Write-Host 'gateway on http://127.0.0.1:18080'
    Write-Host 'send a few requests and watch the "dead" instance get excluded:'
    Write-Host '  foreach ($i in 1..10) {'
    Write-Host '    try { (Invoke-WebRequest -Uri http://127.0.0.1:18080/v1/chat/completions -Method POST `'
    Write-Host '      -ContentType application/json `'
    Write-Host '      -Body ''{"model":"llama3.1","messages":[{"role":"user","content":"hi"}]}'' -UseBasicParsing).StatusCode }'
    Write-Host '    catch { $_.Exception.Response.StatusCode.value__ }'
    Write-Host '  }'
    Write-Host ''
    Write-Host 'Ctrl+C to stop.'

    & "$env:JAVA_HOME\bin\java.exe" -jar $jar.FullName --spring.profiles.active=smoke
} finally {
    if ($upstream -and -not $upstream.HasExited) {
        Stop-Process -Id $upstream.Id -Force -ErrorAction SilentlyContinue
    }
}
