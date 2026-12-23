<#
    Starts a throwaway OpenAI-compatible upstream on port 19999, then packages and starts the gateway
    against it (profile "smoke", gateway on port 18080). Nothing here needs a model or an API key — the
    point is to see the two request paths in README.md end to end. Ctrl+C stops both.
#>
$ErrorActionPreference = 'Stop'
$env:JAVA_HOME = 'C:\Users\xly18\.jdks\ms-17.0.19'

$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo

$python = Get-Command python -ErrorAction SilentlyContinue
if (-not $python) {
    throw 'python is required on PATH to run the throwaway upstream'
}

Write-Host 'starting throwaway upstream on 127.0.0.1:19999 ...'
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

    Write-Host 'gateway on http://127.0.0.1:18080 (Ctrl+C to stop)'
    & "$env:JAVA_HOME\bin\java.exe" -jar $jar.FullName --spring.profiles.active=smoke
} finally {
    if ($upstream -and -not $upstream.HasExited) {
        Stop-Process -Id $upstream.Id -Force -ErrorAction SilentlyContinue
    }
}
