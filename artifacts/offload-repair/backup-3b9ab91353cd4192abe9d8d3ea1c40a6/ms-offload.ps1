param(
    [switch]$NoSync,
    [switch]$Head,
    [Parameter(ValueFromRemainingArguments=$true)][string[]]$Cmd
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'ms-offload-common.ps1')
if (-not $Cmd -or -not ($Cmd -join ' ').Trim()) { throw 'Usage: ms-offload [-NoSync] [-Head] "command"' }
$watch = [Diagnostics.Stopwatch]::StartNew()
$context = Get-OffloadContext
$runId = [Guid]::NewGuid().ToString('N')
$files = @(Get-OffloadSource $context.Workspace)
$digest = Get-OffloadDigest $files
$helper = Join-Path $PSScriptRoot 'ms-offload-remote.py'
$helperHash = (Get-FileHash -LiteralPath $helper -Algorithm SHA256).Hash.ToLowerInvariant()
$remoteHelper = '/tmp/ms-offload-remote-' + $helperHash + '.py'
$state = $null
if (Test-Path -LiteralPath $context.State) { $state = [IO.File]::ReadAllText($context.State) | ConvertFrom-Json }
$sourceId = $runId
if ($NoSync) {
    if (-not $state -or $state.schema -ne 2 -or $state.source_digest -ne $digest -or $state.workspace -ne $context.Workspace) {
        throw '-NoSync requires an unchanged source manifest and a successful v2 snapshot'
    }
    $sourceId = $state.source_id
}
$payload = @{ project = $context.Project; run_id = $runId; source_id = $sourceId; source_digest = $digest }
$archive = Join-Path $env:TEMP ('ms-offload-' + $runId + '.tar.gz')
$list = Join-Path $env:TEMP ('ms-offload-' + $runId + '.files')
try {
    $code = Invoke-OffloadNative 'scp.exe' @('-q','-o','BatchMode=yes','-o','ConnectTimeout=5',$helper,('ms-cluster:' + $remoteHelper))
    if ($code -ne 0) { throw "Helper transfer failed ($code)" }
    if (-not $NoSync) {
        $names = (($files | ForEach-Object { './' + $_.path }) -join [char]0) + [char]0
        [IO.File]::WriteAllText($list, $names, $script:Utf8)
        $code = Invoke-OffloadNative 'tar.exe' @('--no-recursion','-czf',$archive,'-C',$context.Workspace,'--null','-T',$list)
        if ($code -ne 0) { throw "Source archive failed ($code)" }
        $remoteInbox = $context.Base + '/uploads/' + $runId
        $code = Invoke-OffloadNative 'ssh.exe' ($script:SshOptions + @('ms-cluster', ('mkdir -p ' + $remoteInbox)))
        if ($code -ne 0) { throw "Upload directory creation failed ($code)" }
        $remoteArchive = $remoteInbox + '/source.tar.gz'
        $code = Invoke-OffloadNative 'scp.exe' @('-q','-o','BatchMode=yes','-o','ConnectTimeout=5',$archive,('ms-cluster:' + $remoteArchive))
        if ($code -ne 0) { throw "Source transfer failed ($code)" }
        $stage = @{} + $payload
        $stage.files = $files
        $stage.archive = $remoteArchive
        $stage.archive_sha256 = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
        $result = Invoke-OffloadRemote ('python3 -I -B ' + $remoteHelper + ' stage') $stage -Capture
        if ($result.Code -ne 0) { throw "Snapshot validation failed ($($result.Code)): $($result.Text)" }
        $confirmation = $result.Text | ConvertFrom-Json
        if ($confirmation.source_digest -ne $digest -or $confirmation.source_id -ne $sourceId) { throw 'Snapshot receipt mismatch' }
    }
    $localReceipt = @{ schema = 2; workspace = $context.Workspace; project = $context.Project; run_id = $runId;
        source_id = $sourceId; source_digest = $digest; helper = $remoteHelper; status = 'started'; exit_code = $null }
    [IO.File]::WriteAllText($context.State, (ConvertTo-Json $localReceipt -Depth 5), $script:Utf8)
    $runState = Join-Path $env:TEMP ('ms-offload-v2-' + $context.Project + '-' + $runId + '.json')
    [IO.File]::WriteAllText($runState, (ConvertTo-Json $localReceipt -Depth 5), $script:Utf8)
    $payload.command_b64 = [Convert]::ToBase64String($script:Utf8.GetBytes(($Cmd -join ' ')))
    $payload.head = $Head.IsPresent
    $code = Invoke-OffloadRemote ('python3 -I -B ' + $remoteHelper + ' run') $payload
    $localReceipt.status = if ($code -eq 255) { 'transport_failed' } else { 'returned' }
    $localReceipt.exit_code = $code
    [IO.File]::WriteAllText($runState, (ConvertTo-Json $localReceipt -Depth 5), $script:Utf8)
    [IO.File]::WriteAllText($context.State, (ConvertTo-Json $localReceipt -Depth 5), $script:Utf8)
    Write-Host "[ms-offload] run=$runId source=$digest files=$($files.Count) total=$($watch.ElapsedMilliseconds)ms exit=$code"
    exit $code
} finally {
    if (Test-Path -LiteralPath $archive) { Remove-Item -LiteralPath $archive -Force }
    if (Test-Path -LiteralPath $list) { Remove-Item -LiteralPath $list -Force }
}
