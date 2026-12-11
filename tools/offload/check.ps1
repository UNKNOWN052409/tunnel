param([switch]$NoSync)
$ErrorActionPreference = 'Stop'
$command = @'
msc rs status
'@
& (Join-Path $env:USERPROFILE '.local\bin\ms-offload.ps1') -Head -NoSync:$NoSync -Cmd $command
exit $LASTEXITCODE
