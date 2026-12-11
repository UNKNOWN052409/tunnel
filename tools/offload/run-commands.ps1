param([Parameter(Mandatory=$true)][string]$CommandFile, [switch]$Head, [switch]$NoSync)
$ErrorActionPreference = 'Stop'
$command = [IO.File]::ReadAllText([IO.Path]::GetFullPath($CommandFile), (New-Object Text.UTF8Encoding($false)))
& (Join-Path $env:USERPROFILE '.local\bin\ms-offload.ps1') -Head:$Head -NoSync:$NoSync -Cmd $command
exit $LASTEXITCODE
