$ErrorActionPreference = 'Stop'
$env:JAVA_HOME = 'C:\Users\xly18\.jdks\ms-17.0.19'

$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo

& mvn -q -pl modelgate-boot -am package "-DskipTests"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$jar = Get-ChildItem -Path 'modelgate-boot\target' -Filter 'modelgate-boot-*.jar' |
    Where-Object { $_.Name -notmatch '\.original$' } |
    Select-Object -First 1

& "$env:JAVA_HOME\bin\java.exe" -jar $jar.FullName --spring.profiles.active=smoke
