"""One native Rust batch of independent checks on the exact offload snapshot.

Reuse the repository's existing staged/CAS transport; no retries or model calls.
"""
import base64
import concurrent.futures
import contextlib
import io
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys
from types import SimpleNamespace
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools/reality'))
import elastic as E


def strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from strings(item)


def main():
    out = ROOT / 'artifacts/offload-verification'
    out.mkdir(parents=True, exist_ok=False)
    status = subprocess.run(['msc', 'rs', 'status'], capture_output=True, text=True, timeout=60)
    (out / 'nodes.txt').write_text(status.stdout + status.stderr)
    if status.returncode:
        raise ValueError('native scheduler discovery failed')
    ready = set(re.findall(r'^(\S+)\s+ready\s', status.stdout, re.M))
    workers, diagnostics = E.discover()
    workers = {key: worker for key, worker in workers.items() if worker.name in ready}
    if not workers:
        raise ValueError('no eligible registered workers')
    registry = [{'name': worker.name, 'host': worker.host, 'user': worker.user,
                 'port': worker.port, 'local': worker.local} for worker in workers.values()]
    (out / 'eligible.json').write_text(json.dumps({'studios': registry}))
    # This tree came from the transport's verified source archive, not an incremental sync.
    files = sorted(path.relative_to(ROOT).as_posix() for path in ROOT.rglob('*')
                   if path.is_file() and 'artifacts' not in path.relative_to(ROOT).parts)
    stages = ('python-audit', 'python-reality', 'inventory', 'contracts', 'vet', 'build', 'race', 'offload-tests')
    tasks = [{'id': name, 'argv': ['python3', '-I', '-B', 'tools/audit/current_check.py', name],
              'resources': {'cpu': 1, 'memory_mb': 2048 if name == 'race' else 1024},
              'deps': [], 'timeout': 660, 'retry_safe': True, 'max_attempts': 1,
              'outputs': ['artifacts/agent-audit/current/' + name + '.json']}
             for name in stages]
    manifest = {'source': {'root': '../..', 'files': files, 'digest': '0' * 64}, 'tasks': tasks}
    archive = E.snapshot(manifest['source'], out)
    manifest['source']['digest'] = E.digest(archive)
    (out / 'manifest.json').write_text(json.dumps(manifest, indent=2))
    args = SimpleNamespace(state=out / 'staging', studios=str(out / 'eligible.json'),
                           workers=str(out / 'no-extra-registry'), remote_root='/tmp/fabric-offload-checks-' + uuid.uuid4().hex,
                           probe_jobs=min(32, len(workers)), probe_timeout=20)
    capture = io.StringIO()
    with contextlib.redirect_stdout(capture):
        stage_code = E.prepare_batch(args, manifest, archive)
    staged = json.loads(capture.getvalue())
    (out / 'staging.json').write_text(json.dumps(staged, indent=2))
    if stage_code:
        print(json.dumps({'status': 'staging_failed', 'eligible': len(workers), 'receipt': 'artifacts/offload-verification/staging.json'}), flush=True)
        return stage_code
    # Native CLI has no --help. Use its established tasks-file contract directly.
    command = ['msc', 'rs', 'batch', '--tasks-file', staged['tasks_file'], '--per-node', '1',
               '--retries', '0', '--timeout', '840', '--transport', 'ssh', '--json']
    env = dict(__import__('os').environ, MSCOMPUTE_STATE_DIR=staged['scheduler_state'])
    print(json.dumps({'phase': 'batch', 'eligible_nodes': len(workers), 'tasks': list(stages), 'source_digest': E.digest(archive),
                      'command': shlex.join(command), 'retries': 0}), flush=True)
    completed = subprocess.run(command, env=env, capture_output=True, text=True, timeout=960)
    (out / 'native-stdout.json').write_text(completed.stdout)
    (out / 'native-stderr.txt').write_text(completed.stderr)
    try:
        data = json.loads(completed.stdout)
        texts = list(strings(data))
    except ValueError:
        texts = [completed.stdout]
    bundles = 0
    receipts = []
    for text in texts:
        for raw in re.findall(r'REALITY_BUNDLE_BEGIN\s*(.*?)\s*REALITY_BUNDLE_END', text, re.S):
            bundle = json.loads(raw)
            for name, encoded in bundle.items():
                E.relative(name)
                if not name.startswith('artifacts/reality/native/'):
                    raise ValueError('unexpected native artifact path')
                path = ROOT / name
                path.parent.mkdir(parents=True, exist_ok=True)
                payload = base64.b64decode(encoded, validate=True)
                if path.exists() and path.read_bytes() != payload:
                    raise ValueError('conflicting native artifact')
                path.write_bytes(payload)
            bundles += 1
        for line in text.splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if isinstance(value, dict) and value.get('kind') == 'native_receipt':
                receipts.append(value)
    unique = {item['task']: item for item in receipts}
    valid = (completed.returncode == 0 and set(unique) == set(stages)
             and len(receipts) == len(stages) and all(item['exit_code'] == 0 for item in receipts)
             and bundles == len(stages))
    summary = {'status': 'passed' if valid else 'failed_or_incomplete', 'native_exit_code': completed.returncode,
               'eligible_nodes': len(workers), 'expected_tasks': list(stages), 'receipt_count': len(receipts),
               'bundles': bundles, 'receipts': receipts, 'source_digest': E.digest(archive), 'automatic_retries': 0}
    (out / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary), flush=True)
    return 0 if valid else 1


if __name__ == '__main__':
    sys.exit(main())
