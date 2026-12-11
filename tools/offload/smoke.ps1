param([switch]$Worker, [switch]$NoSync)
$ErrorActionPreference = 'Stop'
$command = @'
python3 -I -B tools/offload/smoke.py "space value" '$HOME;literal"quote'
'@
$scriptPath = Join-Path $env:USERPROFILE '.local\bin\ms-offload.ps1'
& $scriptPath -Head:(-not $Worker.IsPresent) -NoSync:$NoSync -Cmd $command
exit $LASTEXITCODE
