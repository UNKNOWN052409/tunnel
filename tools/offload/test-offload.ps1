#requires -Version 5.0
[CmdletBinding()]
param([string]$InstalledBin = (Join-Path $env:USERPROFILE '.local\bin'))
Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Stop'
$script:Checks = 0
$script:Failures = 0
function Assert-Fixture([bool]$Condition, [string]$Message) {
    $script:Checks++
    if (-not $Condition) { $script:Failures++; Write-Host "FAIL: $Message" -ForegroundColor Red }
}
# These helpers belong to this fixture, not the installed implementation.
function Convert-FixtureWireCommand([string]$Text) {
    $utf8 = New-Object System.Text.UTF8Encoding($false, $true)
    $wire = [Convert]::ToBase64String($utf8.GetBytes($Text))
    if ($wire -notmatch '^[A-Za-z0-9+/]*={0,2}$') { throw 'Invalid base64 wire alphabet' }
    return $utf8.GetString([Convert]::FromBase64String($wire))
}
function Test-FixtureArtifactPath([string]$Path) {
    # Conservative portable relative-path policy; no filesystem or installed calls.
    if ([string]::IsNullOrWhiteSpace($Path) -or $Path -notmatch '^[A-Za-z0-9_./-]+$') { return $false }
    if ($Path.StartsWith('/') -or $Path.StartsWith('-')) { return $false }
    foreach ($part in $Path.Split('/')) {
        if ($part -eq '' -or $part -eq '.' -or $part -eq '..') { return $false }
    }
    return $true
}
Write-Host 'Offline AST/static guards and standalone safety fixtures only; no real dispatch, sync, pull, or network executes.'
Write-Host 'Roundtrip/path fixtures exercise TEST helpers, not installed forwarding or installed validators.'
$offload = Join-Path $InstalledBin 'ms-offload.ps1'
$pull = Join-Path $InstalledBin 'ms-pull.ps1'
$files = @((Get-ChildItem -LiteralPath $PSScriptRoot -Filter '*.ps1' -File -Recurse).FullName)
$files = @($files + @($offload, $pull) | Sort-Object -Unique)
$sources = @{}
foreach ($file in $files) {
    if (-not (Test-Path -LiteralPath $file -PathType Leaf)) {
        Assert-Fixture $false "Required PowerShell script exists: $file"
        continue
    }
    $tokens = $null; $errors = $null
    $ast = [System.Management.Automation.Language.Parser]::ParseFile($file, [ref]$tokens, [ref]$errors)
    Assert-Fixture (@($errors).Count -eq 0) "AST parse: $file"
    foreach ($errorItem in $errors) { Write-Host ("  line {0}: {1}" -f $errorItem.Extent.StartLineNumber, $errorItem.Message) }
    $source = $ast.Extent.Text
    $sources[$file] = $source
    if ($file -ieq $PSCommandPath) { continue } # Do not match this fixture's guard patterns.
    $pty = '(?m)(?i:\bssh(?:\.exe)?)\b[^\r\n]*?(?:\s|["''])-t{1,2}(?=\s|["'']|$)|(?i:RequestTTY\s*=\s*(?:yes|force))'
    Assert-Fixture ($source -cnotmatch $pty) "No SSH PTY request: $file"
    Assert-Fixture ($source -notmatch '(?i)\bbash(?:\.exe)?["'']?\s*,?\s*["'']?-lc\b') "No nested bash login command: $file"
    $timestampSync = '(?i)ms-sync-[^\r\n]*\.ts\b|LastWriteTime\s*-(?:gt|ge)\b'
    Assert-Fixture ($source -notmatch $timestampSync) "No legacy timestamp-only source freshness: $file"
    if ($file -ine $pull) { continue }
    # Conservative guard: native archive stdout must bypass PowerShell text pipelines/redirection.
    $nativePipes = @($ast.FindAll({
        param($node)
        if ($node -isnot [System.Management.Automation.Language.PipelineAst]) { return $false }
        if ($node.PipelineElements.Count -lt 2) { return $false }
        $first = $node.PipelineElements[0]
        return ($first -is [System.Management.Automation.Language.CommandAst] -and
            $first.GetCommandName() -match '(?i)(^|[\\/])(?:ssh|tar)(?:\.exe)?$')
    }, $true))
    Assert-Fixture ($nativePipes.Count -eq 0) 'Pull does not pipe native SSH/tar stdout through PowerShell'
    $nativeRedirects = @($ast.FindAll({
        param($node)
        return ($node -is [System.Management.Automation.Language.FileRedirectionAst] -and
            @('Output', 'All') -contains [string]$node.FromStream -and
            $node.Parent -is [System.Management.Automation.Language.CommandAst] -and
            $node.Parent.GetCommandName() -match '(?i)(^|[\\/])(?:ssh|tar)(?:\.exe)?$')
    }, $true))
    Assert-Fixture ($nativeRedirects.Count -eq 0) 'Pull does not use PowerShell file redirection for native archive stdout'
    Assert-Fixture ($source -notmatch '/root/projects/\$') 'Pull does not reconstruct the legacy presumed head project directory'
}
foreach ($file in @($offload, $pull)) {
    if (-not $sources.ContainsKey($file)) { continue }
    Assert-Fixture ($sources[$file] -match '(?i)\bUTF-?8(?:Encoding)?\b') "Explicit UTF8 encoding: $file"
}
if ($sources.ContainsKey($offload)) {
    Assert-Fixture ($sources[$offload] -match '(?i)ToBase64String|b64encode') 'Offload has a base64 command encoder'
}
foreach ($name in @('ms-offload', 'ms-pull')) {
    $wrapper = Join-Path $InstalledBin ($name + '.cmd')
    if (-not (Test-Path -LiteralPath $wrapper -PathType Leaf)) {
        Assert-Fixture $false "Required wrapper exists: $wrapper"
        continue
    }
    $text = [System.IO.File]::ReadAllText($wrapper)
    Assert-Fixture ($text -match '%\*') "Wrapper statically forwards all arguments: $name"
    Assert-Fixture ($text -match '(?i)\bpowershell(?:\.exe)?\b') "Wrapper uses Windows PowerShell: $name"
    Assert-Fixture ($text -match '(?i)-NoProfile\b' -and $text -match '(?i)-File\b') "Wrapper uses a script without profiles: $name"
    Assert-Fixture ($text -match [regex]::Escape($name + '.ps1')) "Wrapper references its installed script: $name"
}
$payloads = @(
    ''
    'printf "%s\n" ''spaces $HOME; $(id)''; echo "quote\""'
    "first line`nsecond line`r`n`$x='semi;colon'`tend"
    ('echo "' + [char]0x03bb + [char]0x4e2d + [char]0x00e9 + ' $x; spaces"')
)
$index = 0
foreach ($payload in $payloads) {
    $index++
    $decoded = Convert-FixtureWireCommand $payload
    Assert-Fixture ([string]::Equals($payload, $decoded, [StringComparison]::Ordinal)) "Exact UTF8/base64 command roundtrip $index"
}
foreach ($path in @('artifacts/result.json', 'nested-dir/file_1.txt', 'file', 'sub/-name')) {
    Assert-Fixture (Test-FixtureArtifactPath $path) "Standalone path fixture accepts: $path"
}
$badPaths = @('', $null, '../escape', 'a/../b', './x', 'a/./b', '/root/x', '-C',
    'C:/temp/x', 'C:temp', '\\server\share', 'a\..\b', 'a//b', 'a/', 'x;id', 'a:b', '*', "a`nb", "a`0b")
foreach ($path in $badPaths) {
    Assert-Fixture (-not (Test-FixtureArtifactPath $path)) 'Standalone path fixture rejects unsafe/ambiguous input'
}
# Exercise the real native stdin/argument bridge without opening a network connection.
. (Join-Path $InstalledBin 'ms-offload-common.ps1')
$child = '$ProgressPreference = "SilentlyContinue"; [Console]::InputEncoding = New-Object Text.UTF8Encoding($false); [Console]::OutputEncoding = New-Object Text.UTF8Encoding($false); [Console]::Write([Console]::In.ReadToEnd())'
$encodedChild = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($child))
foreach ($payload in $payloads) {
    $actual = Invoke-OffloadNative 'powershell.exe' @('-NoLogo','-NoProfile','-NonInteractive','-EncodedCommand',$encodedChild) -InputText $payload -Capture
    Assert-Fixture ($actual.Code -eq 0 -and $actual.Text -ceq $payload) 'Real native UTF8 stdin roundtrip'
}
foreach ($path in @('../escape', 'a/../b', '/root/x', 'C:/temp/x', 'a//b')) {
    Assert-Fixture (-not (Test-OffloadRelative $path)) 'Installed relative-path validator rejects traversal'
}
Write-Host ("{0} checks; {1} failures. No real dispatch was executed or proved." -f $script:Checks, $script:Failures)
if ($script:Failures -gt 0) { throw 'Offline offload fixtures failed; inspect FAIL lines above.' }
