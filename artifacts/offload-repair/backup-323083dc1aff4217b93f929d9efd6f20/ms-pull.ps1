param(
  [Parameter(Mandatory=$true)][string[]]$Paths,
  [Parameter(Mandatory=$true)][string]$Destination
)
$ErrorActionPreference = 'Stop'
$env:Path = "C:\Windows\System32;C:\Windows\System32\OpenSSH;$env:Path"
$taskWorkspace = (Get-Location).Path
$taskProject = ((Split-Path -Leaf $taskWorkspace) -replace '[^a-zA-Z0-9-]+', '-').Trim('-').ToLower()
$taskDestination = [System.IO.Path]::GetFullPath((Join-Path $taskWorkspace $Destination))
$taskWorkspacePrefix = $taskWorkspace.TrimEnd('\') + '\'
if (-not $taskDestination.StartsWith($taskWorkspacePrefix, [StringComparison]::OrdinalIgnoreCase)) { throw 'Pull destination must stay inside the current workspace' }
if (Test-Path -LiteralPath $taskDestination) { throw 'Pull destination already exists; choose a fresh artifact directory' }
foreach ($taskPath in $Paths) {
  if ($taskPath -notmatch '^[a-zA-Z0-9_./-]+$' -or $taskPath.StartsWith('/') -or $taskPath.StartsWith('-') -or $taskPath.Split('/') -contains '..' -or $taskPath.Split('/') -contains '.') { throw 'Pull paths must be plain relative paths without traversal' }
}
$taskId = [Guid]::NewGuid().ToString('N')
$taskRemoteArchive = "/tmp/ms-pull-$taskProject-$taskId.tar.gz"
$taskArchive = Join-Path $env:TEMP "ms-pull-$taskId.tar.gz"
$taskSshOptions = @('-o','ConnectTimeout=5','-o','BatchMode=yes')
$taskMembers = ($Paths | ForEach-Object { "'$_'" }) -join ' '
try {
  ssh @taskSshOptions ms-cluster "tar -czf '$taskRemoteArchive' -C '/root/projects/$taskProject' -- $taskMembers"
  if ($LASTEXITCODE -ne 0) { throw 'Remote artifact archive failed' }
  scp @taskSshOptions "ms-cluster:$taskRemoteArchive" $taskArchive
  if ($LASTEXITCODE -ne 0) { throw 'Artifact transfer failed' }
  New-Item -ItemType Directory -Path $taskDestination | Out-Null
  tar -xzf $taskArchive -C $taskDestination
  if ($LASTEXITCODE -ne 0) { throw 'Artifact extraction failed' }
  Write-Host "[ms-pull] Retrieved scoped artifacts to $taskDestination"
} finally {
  if (Test-Path -LiteralPath $taskArchive) { Remove-Item -LiteralPath $taskArchive -Force }
  ssh @taskSshOptions ms-cluster "rm -f '$taskRemoteArchive'"
}
