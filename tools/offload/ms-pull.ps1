param(
    [Parameter(Mandatory=$true)][string[]]$Paths,
    [Parameter(Mandatory=$true)][string]$Destination,
    [string]$RunId
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'ms-offload-common.ps1')
$context = Get-OffloadContext
if (-not (Test-Path -LiteralPath $context.State)) { throw 'No v2 offload run receipt for this workspace' }
$receiptPath = $context.State
if ($RunId) {
    if ($RunId -notmatch '^[a-f0-9]{32}$') { throw 'Invalid run identity' }
    $retained = Join-Path $env:TEMP ('ms-offload-v2-' + $context.Project + '-' + $RunId + '.json')
    if (Test-Path -LiteralPath $retained) { $receiptPath = $retained }
    # Early v2 runs retain their verified execution receipt on the head only.
}
$state = [IO.File]::ReadAllText($receiptPath, $script:Utf8) | ConvertFrom-Json
if ($state.schema -ne 2 -or $state.workspace -ne $context.Workspace -or $state.project -ne $context.Project) { throw 'Wrong workspace receipt' }
if (-not $RunId) { $RunId = $state.run_id }
if ($RunId -notmatch '^[a-f0-9]{32}$' -or $state.helper -notmatch '^/tmp/ms-offload-remote-[a-f0-9]{64}\.py$') { throw 'Invalid run/helper identity' }
foreach ($path in $Paths) { if (-not (Test-OffloadRelative $path)) { throw "Unsafe artifact path: $path" } }
$destinationPath = [IO.Path]::GetFullPath((Join-Path $context.Workspace $Destination))
$ancestor = [IO.Directory]::GetParent($destinationPath)
while ($ancestor) {
    if ($ancestor.Exists -and ($ancestor.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Destination crosses a linked directory' }
    $ancestor = $ancestor.Parent
}
if (-not $destinationPath.StartsWith($context.Workspace + '\', [StringComparison]::OrdinalIgnoreCase)) { throw 'Destination must stay inside this workspace' }
if (Test-Path -LiteralPath $destinationPath) { throw 'Destination exists; choose a new empty artifact directory' }
$payload = @{ project = $context.Project; run_id = $RunId; paths = $Paths }
$result = Invoke-OffloadRemote ('python3 -I -B ' + $state.helper + ' pack') $payload -Capture
if ($result.Code -ne 0) { throw "Artifact pack failed ($($result.Code)): $($result.Text)" }
$packed = $result.Text | ConvertFrom-Json
if ($packed.archive -notmatch '^/tmp/ms-offload-pull-[a-f0-9]{32}\.zip$' -or $packed.sha256 -notmatch '^[a-f0-9]{64}$') { throw 'Invalid artifact receipt' }
$local = Join-Path $env:TEMP ('ms-pull-' + [Guid]::NewGuid().ToString('N') + '.zip')
try {
    $code = Invoke-OffloadNative 'scp.exe' @('-q','-o','BatchMode=yes','-o','ConnectTimeout=5',('ms-cluster:' + $packed.archive),$local)
    if ($code -ne 0) { throw "Artifact transfer failed ($code)" }
    if ((Get-FileHash -LiteralPath $local -Algorithm SHA256).Hash.ToLowerInvariant() -ne $packed.sha256) { throw 'Artifact checksum mismatch' }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($local)
    try {
        $seen = New-Object 'System.Collections.Generic.HashSet[string]' ([StringComparer]::OrdinalIgnoreCase)
        [long]$total = 0
        if ($zip.Entries.Count -gt 100000) { throw 'Too many artifact entries' }
        foreach ($entry in $zip.Entries) {
            $name = $entry.FullName
            if (-not (Test-OffloadRelative $name) -or -not $seen.Add($name)) { throw 'Unsafe or duplicate archive member' }
            $kind = ($entry.ExternalAttributes -shr 16) -band 0xF000
            if ($kind -ne 0 -and $kind -ne 0x8000) { throw 'Artifact links and special files are not allowed' }
            $total += $entry.Length
            if ($total -gt 4GB) { throw 'Artifact extraction exceeds byte budget' }
        }
        [IO.Directory]::CreateDirectory($destinationPath) | Out-Null
        foreach ($entry in $zip.Entries) {
            $target = [IO.Path]::GetFullPath((Join-Path $destinationPath $entry.FullName.Replace('/','\')))
            if (-not $target.StartsWith($destinationPath + '\', [StringComparison]::OrdinalIgnoreCase)) { throw 'Artifact escapes destination' }
            [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($target)) | Out-Null
            $input = $entry.Open()
            $output = New-Object IO.FileStream($target, [IO.FileMode]::CreateNew)
            try { $input.CopyTo($output) } finally { $input.Dispose(); $output.Dispose() }
        }
    } finally { $zip.Dispose() }
    Write-Host "[ms-pull] run=$RunId files=$($packed.files) sha256=$($packed.sha256) destination=$destinationPath"
} finally {
    if (Test-Path -LiteralPath $local) { Remove-Item -LiteralPath $local -Force }
}
