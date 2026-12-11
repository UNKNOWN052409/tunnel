$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'ms-offload-common.ps1')
$expected = '6574d4c214016a1f836c82edcb9e2ce3ad4d53b1925da497f14992031e366da6'
foreach ($name in @('head-smoke','worker-smoke')) {
    $path = Join-Path (Get-Location).Path ('artifacts\offload-repair\' + $name + '\artifacts\offload-smoke\utf8.txt')
    if ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant() -ne $expected) { throw "UTF8 artifact bytes changed: $name" }
}
$temporary = Join-Path $env:TEMP ('ms-source-fixture-' + [Guid]::NewGuid().ToString('N'))
[IO.Directory]::CreateDirectory($temporary) | Out-Null
try {
    $file = Join-Path $temporary 'keep.md'
    [IO.File]::WriteAllText($file, 'old', $script:Utf8)
    $stamp = [IO.File]::GetLastWriteTimeUtc($file)
    $first = Get-OffloadDigest @(Get-OffloadSource $temporary)
    [IO.File]::WriteAllText($file, 'new', $script:Utf8)
    [IO.File]::SetLastWriteTimeUtc($file, $stamp)
    $second = Get-OffloadDigest @(Get-OffloadSource $temporary)
    if ($first -eq $second) { throw 'Equal size/timestamp concealed a content change' }
    [IO.File]::WriteAllText((Join-Path $temporary 'deleted.md'), 'x', $script:Utf8)
    $beforeDelete = Get-OffloadDigest @(Get-OffloadSource $temporary)
    [IO.File]::Delete((Join-Path $temporary 'deleted.md'))
    $afterDelete = Get-OffloadDigest @(Get-OffloadSource $temporary)
    if ($beforeDelete -eq $afterDelete) { throw 'Source deletion was not detected' }
    [IO.Directory]::CreateDirectory((Join-Path $temporary 'artifacts')) | Out-Null
    [IO.File]::WriteAllText((Join-Path $temporary 'artifacts\ignored.json'), '{}', $script:Utf8)
    if ($afterDelete -ne (Get-OffloadDigest @(Get-OffloadSource $temporary))) { throw 'Generated output changed the source fingerprint' }
    Write-Host '5 checks passed: head/worker artifact bytes, same-timestamp content drift, deletion, generated-output exclusion.'
} finally { [IO.Directory]::Delete($temporary, $true) }
