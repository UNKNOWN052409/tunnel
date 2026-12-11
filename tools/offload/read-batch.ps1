$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'ms-offload-common.ps1')
$source = [IO.File]::ReadAllText((Join-Path $PSScriptRoot 'summarize.py'), $script:Utf8)
$command = 'python3 -I -B - /root/projects/network-tunnel-latest-c459f4065c77/.ms-offload/runs/9fd6c0a18cac4765b75766001e58d484/work/artifacts/offload-verification /root/projects/network-tunnel-latest-c459f4065c77/.ms-offload/runs/9fd6c0a18cac4765b75766001e58d484/work/artifacts/offload-stage-summary'
$code = Invoke-OffloadNative 'ssh.exe' ($script:SshOptions + @('ms-cluster',$command)) -InputText $source
exit $code
