$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'ms-offload-common.ps1')
$source = @'
import json, pathlib
root = pathlib.Path('/root/projects/network-tunnel-latest-c459f4065c77/.ms-offload/runs/9fd6c0a18cac4765b75766001e58d484/work/artifacts/offload-stage-summary')
for task in ('contracts','race','offload-tests','python-audit','python-reality'):
    value = json.loads((root/(task+'.json')).read_text())
    print('TASK',task,'ERROR',value.get('error'))
    for result in value.get('results',{}).values():
        for key in ('stdout','stderr'):
            lines=result.get(key,'').splitlines()
            if task in ('race','python-audit','python-reality'):
                lines=[line for line in lines if any(word in line for word in ('FAIL','Error','error','panic','timed out','sensors_properties','orchestration','scheduler','Ran ','OK','provenance'))]
            print(key, '\n'.join(lines)[:8000])
'@
$code = Invoke-OffloadNative 'ssh.exe' ($script:SshOptions + @('ms-cluster','python3 -I -B -')) -InputText $source
exit $code
