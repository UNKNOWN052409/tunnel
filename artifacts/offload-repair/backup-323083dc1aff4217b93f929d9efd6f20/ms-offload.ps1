param(
  [switch]$NoSync,
  [switch]$Head,
  [Parameter(ValueFromRemainingArguments=$true)][string[]]$Cmd
)
$ErrorActionPreference = "Stop"
# Guarantee ssh, tar, cmd are ALWAYS in PATH even inside stripped subagent shells
$env:Path = "C:\Windows\System32;C:\Windows\System32\OpenSSH;$env:Path"

if (-not $Cmd -or $Cmd.Count -eq 0) { Write-Host "Usage: ms-offload [-NoSync] [-Head] <command>"; exit 1 }
$sw = [Diagnostics.Stopwatch]::StartNew()
$cmdStr = ($Cmd -join " ")
$cwd = (Get-Location).Path
$proj = ((Split-Path -Leaf $cwd) -replace '[^a-zA-Z0-9-]+', '-').Trim('-').ToLower()
if (-not $proj) { $proj = "default" }
$remoteDir = "/root/projects/$proj"
$b64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($cmdStr))
$marker = "$env:TEMP\ms-sync-$proj.ts"
$sshOpts = @(
  "-o", "ConnectTimeout=5",
  "-o", "ServerAliveInterval=15",
  "-o", "ServerAliveCountMax=2",
  "-o", "BatchMode=yes"
)
$sshOptionText = $sshOpts -join ' '
$tarEx = "--exclude=node_modules --exclude=target --exclude=.git --exclude=.venv --exclude=venv --exclude=__pycache__ --exclude=dist --exclude=build --exclude=out --exclude=coverage --exclude=.next --exclude=.turbo --exclude=evidence --exclude=artifacts --exclude=*.zip --exclude=*.exe --exclude=*.mp4 --exclude=*.blend"
$skipRe = '\\(node_modules|target|\.git|\.venv|venv|__pycache__|dist|build|out|coverage|\.next|\.turbo|evidence|artifacts)\\|\.(zip|exe|mp4|blend)$'

$syncMs = 0
if (-not $NoSync) {
  $needFull = -not (Test-Path $marker)
  $changed = @()
  if (-not $needFull) {
    $lastTime = (Get-Item $marker).LastWriteTime
    $changed = Get-ChildItem -Recurse -File -ErrorAction SilentlyContinue |
      Where-Object { $_.LastWriteTime -gt $lastTime -and $_.FullName -notmatch $skipRe } |
      ForEach-Object { $_.FullName.Substring($cwd.Length + 1).Replace('\','/') }
    if ($changed.Count -gt 50) { $needFull = $true }
  }
  if ($needFull) {
    cmd /c "tar $tarEx -czf - . | ssh $sshOptionText ms-cluster `"mkdir -p '$remoteDir' && tar -xzf - -C '$remoteDir'`""
    if ($LASTEXITCODE -ne 0) { Write-Error "[ms-offload] Fast-fail: sync failed in $($sw.ElapsedMilliseconds)ms"; exit $LASTEXITCODE }
  } elseif ($changed.Count -gt 0) {
    $listFile = Join-Path $env:TEMP ("ms-files-{0}-{1}.txt" -f $proj, [Guid]::NewGuid().ToString("N"))
    try {
      [System.IO.File]::WriteAllLines($listFile, $changed, (New-Object System.Text.UTF8Encoding($false)))
      cmd /c "tar -czf - -T `"$listFile`" | ssh $sshOptionText ms-cluster `"mkdir -p '$remoteDir' && tar -xzf - -C '$remoteDir'`""
      $syncExitCode = $LASTEXITCODE
    } finally {
      if (Test-Path -LiteralPath $listFile) { Remove-Item -LiteralPath $listFile -Force }
    }
    if ($syncExitCode -ne 0) { Write-Error "[ms-offload] Fast-fail: delta sync failed"; exit $syncExitCode }
  }
  Set-Content -Path $marker -Value (Get-Date).ToString("o") -Encoding ASCII
  $syncMs = $sw.ElapsedMilliseconds
}

if ($Head) {
  ssh -t @sshOpts ms-cluster "cd '$remoteDir' && bash -lc `"`$(echo '$b64' | base64 -d)`""
} else {
  ssh -t @sshOpts ms-cluster "cd '$remoteDir' && /usr/local/bin/ms-offload `"`$(echo '$b64' | base64 -d)`""
}
$ec = $LASTEXITCODE
Write-Host ("[ms-offload] sync=${syncMs}ms | total=$($sw.ElapsedMilliseconds)ms | exit=$ec") -ForegroundColor DarkGray
exit $ec
