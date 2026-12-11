$ErrorActionPreference = 'Stop'
$target = Join-Path $env:USERPROFILE '.local\bin'
$backup = Join-Path (Get-Location).Path ('artifacts\offload-repair\backup-' + [Guid]::NewGuid().ToString('N'))
[IO.Directory]::CreateDirectory($backup) | Out-Null
$names = @('ms-offload.ps1','ms-pull.ps1','ms-offload-common.ps1','ms-offload-remote.py','ms-offload.cmd','ms-pull.cmd')
foreach ($name in $names) {
    $installed = Join-Path $target $name
    if (Test-Path -LiteralPath $installed) { [IO.File]::Copy($installed, (Join-Path $backup $name), $false) }
}
foreach ($name in $names) {
    $source = Join-Path $PSScriptRoot $name
    if (-not (Test-Path -LiteralPath $source)) { throw "Missing installer input: $name" }
}
foreach ($name in $names) { [IO.File]::Copy((Join-Path $PSScriptRoot $name), (Join-Path $target $name), $true) }
Write-Host "Installed shared offload repair. Backups: $backup"
