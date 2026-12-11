Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Stop'
$script:Utf8 = New-Object System.Text.UTF8Encoding($false)

function ConvertTo-NativeArgument([string]$Value) {
    if ($Value.Length -gt 0 -and $Value -notmatch '[\s"]') { return $Value }
    $escaped = [regex]::Replace($Value, '(\\*)"', '$1$1\"')
    $escaped = [regex]::Replace($escaped, '(\\+)$', '$1$1')
    return '"' + $escaped + '"'
}

function Invoke-OffloadNative {
    param([string]$Program, [string[]]$Arguments, [string]$InputText = '', [switch]$Capture)
    $info = New-Object System.Diagnostics.ProcessStartInfo
    $info.FileName = $Program
    $info.Arguments = (($Arguments | ForEach-Object { ConvertTo-NativeArgument $_ }) -join ' ')
    $info.UseShellExecute = $false
    $info.RedirectStandardInput = $true
    $info.RedirectStandardOutput = $Capture.IsPresent
    if ($Capture) { $info.StandardOutputEncoding = $script:Utf8 }
    $process = New-Object System.Diagnostics.Process
    $process.StartInfo = $info
    if (-not $process.Start()) { throw "Cannot start $Program" }
    try {
        $writer = New-Object IO.StreamWriter($process.StandardInput.BaseStream, $script:Utf8)
        $writer.Write($InputText)
        $writer.Flush()
        $process.StandardInput.Close()
        $text = if ($Capture) { $process.StandardOutput.ReadToEnd() } else { $null }
        $process.WaitForExit()
        if ($Capture) { return @{ Code = $process.ExitCode; Text = $text } }
        return $process.ExitCode
    } finally { $process.Dispose() }
}

function Get-OffloadContext {
    $workspace = [IO.Path]::GetFullPath((Get-Location).Path).TrimEnd('\')
    $slug = ((Split-Path -Leaf $workspace) -replace '[^a-zA-Z0-9-]+', '-').Trim('-').ToLowerInvariant()
    if (-not $slug) { $slug = 'project' }
    $hash = [Security.Cryptography.SHA256]::Create()
    try { $identity = ([BitConverter]::ToString($hash.ComputeHash($script:Utf8.GetBytes($workspace.ToLowerInvariant())))).Replace('-', '').ToLowerInvariant().Substring(0, 12) }
    finally { $hash.Dispose() }
    $project = $slug + '-' + $identity
    $state = Join-Path $env:TEMP ('ms-offload-v2-' + $project + '.json')
    return @{ Workspace = $workspace; Project = $project; State = $state; Base = '/root/projects/' + $project + '/.ms-offload' }
}

function Get-OffloadSource([string]$Root) {
    $skip = @('.git','.hg','.svn','.omc','node_modules','target','.venv','venv','__pycache__','dist','build','out','coverage','.next','.turbo','evidence','artifacts','.audit-input','.audit-work','.reality-input')
    $files = New-Object 'System.Collections.Generic.List[object]'
    $pending = New-Object 'System.Collections.Generic.Stack[string]'
    $pending.Push($Root)
    while ($pending.Count) {
        foreach ($entry in Get-ChildItem -LiteralPath $pending.Pop() -Force -ErrorAction Stop) {
            if ($skip -contains $entry.Name) { continue }
            if ($entry.Name -match '(?i)^\.env|^settings(?:\.|$)|credentials|^\.mcp\.|\.(pem|key|p12|pfx)$|^id_(rsa|ed25519|ecdsa)') { continue }
            if ($entry.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Linked source is not allowed: $($entry.FullName)" }
            if ($entry.PSIsContainer) { $pending.Push($entry.FullName); continue }
            if ($entry.Extension -match '(?i)^\.(zip|exe|dll|mp4|blend)$') { continue }
            $relative = $entry.FullName.Substring($Root.Length + 1).Replace('\','/')
            if ($relative -match '[\x00-\x1f:]' -or $relative.Split('/') -contains '..') { throw 'Invalid source path' }
            $stream = [IO.File]::OpenRead($entry.FullName)
            $hash = [Security.Cryptography.SHA256]::Create()
            try { $digest = ([BitConverter]::ToString($hash.ComputeHash($stream))).Replace('-','').ToLowerInvariant() }
            finally { $stream.Dispose(); $hash.Dispose() }
            $files.Add(@{ path = $relative; bytes = [long]$entry.Length; sha256 = $digest })
        }
    }
    return @($files | Sort-Object { $_.path })
}

function Get-OffloadDigest($Files) {
    $hash = [Security.Cryptography.SHA256]::Create()
    $canonical = (($Files | ForEach-Object { $_.path + "`t" + $_.bytes + "`t" + $_.sha256 }) -join "`n")
    try { return ([BitConverter]::ToString($hash.ComputeHash($script:Utf8.GetBytes($canonical)))).Replace('-','').ToLowerInvariant() }
    finally { $hash.Dispose() }
}

function Test-OffloadRelative([string]$Path) {
    if (-not $Path -or $Path -match '[\x00-\x1f\\:]' -or $Path.StartsWith('/') -or $Path.StartsWith('-')) { return $false }
    foreach ($part in $Path.Split('/')) {
        if ($part -in @('', '.', '..') -or $part.EndsWith('.') -or $part.EndsWith(' ')) { return $false }
    }
    return $true
}

$script:SshOptions = @('-T','-o','BatchMode=yes','-o','ConnectTimeout=5','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=2')
function Invoke-OffloadRemote([string]$Command, $Payload, [switch]$Capture) {
    $json = ConvertTo-Json -InputObject $Payload -Depth 12 -Compress
    Invoke-OffloadNative -Program 'ssh.exe' -Arguments ($script:SshOptions + @('ms-cluster', $Command)) -InputText ($json + "`n") -Capture:$Capture
}
