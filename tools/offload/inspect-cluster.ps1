$ErrorActionPreference = 'Stop'
# This is a Windows SSH contract probe, not a project build or test.
$inspection = @'
import json, pathlib, re, shutil
paths = [pathlib.Path('/usr/local/bin/ms-offload'), pathlib.Path('/root/.local/bin/msc')]
files = []
for path in paths:
    if not path.is_file():
        continue
    lines = []
    for line in path.read_text(errors='replace').splitlines()[:180]:
        lines.append('[credential-related line omitted]' if re.search(r'(?i)token|password|secret|api.?key|cookie|authorization', line) else line)
    files.append({'path': str(path), 'source': '\n'.join(lines)})
base = pathlib.Path('/root/mscompute/rust-scheduler/target')
print(json.dumps({'files': files, 'scheduler_candidates': [str(p) for p in base.glob('*/ms*')] if base.is_dir() else [], 'tools': {name: shutil.which(name) for name in ('python3', 'ssh', 'tar', 'rsync')}}, indent=2))
'@
$inspection | & ssh -T -o BatchMode=yes -o ConnectTimeout=5 ms-cluster 'python3 -I -'
exit $LASTEXITCODE
