"""Real transport probe: exact argv, clean source and durable UTF-8 artifacts."""
import hashlib
import json
from pathlib import Path
import socket
import sys


root = Path.cwd()
assert sys.argv[1:] == ['space value', '$HOME;literal"quote'], repr(sys.argv)
assert not (root / 'docs/rule.md').exists(), 'deleted local file leaked from an old remote sync'
raw = 'UTF-8: λ中文; dollar=$HOME; quote="\n'.encode('utf-8')
output = root / 'artifacts/offload-smoke'
output.mkdir(parents=True, exist_ok=True)
(output / 'utf8.txt').write_bytes(raw)
report = {'argv': sys.argv[1:], 'hostname': socket.gethostname(), 'cwd': str(root),
          'deleted_local_file_absent': True, 'artifact_sha256': hashlib.sha256(raw).hexdigest()}
(output / 'receipt.json').write_text(json.dumps(report, indent=2) + '\n')
print(json.dumps(report), flush=True)
