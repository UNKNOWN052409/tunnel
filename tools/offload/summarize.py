"""Decode captured native result objects. Data stays outside Python import paths."""
import argparse
import base64
import hashlib
import io
import json
from pathlib import Path
import tarfile


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('input', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    summary = {}
    # Native stdout contains only JSON + encoded trusted receipts; objects are never imported.
    raw = json.loads((args.input / 'native-stdout.json').read_text())
    def strings(value):
        if isinstance(value, str):
            yield value
        elif isinstance(value, dict):
            for item in value.values():
                yield from strings(item)
        elif isinstance(value, list):
            for item in value:
                yield from strings(item)
    import re
    for text in strings(raw):
        for encoded in re.findall(r'REALITY_BUNDLE_BEGIN\s*(.*?)\s*REALITY_BUNDLE_END', text, re.S):
            bundle = {name: base64.b64decode(value, validate=True) for name, value in json.loads(encoded).items()}
            for name, data in bundle.items():
                if not name.endswith('/report.json'):
                    continue
                task = name.split('/')[-2]
                report = json.loads(data)
                prefix = name.rsplit('/', 1)[0] + '/objects/'
                records = []
                for attempt in report['attempts']:
                    if not attempt.get('result'):
                        records.append({'state': attempt.get('state')})
                        continue
                    metadata = json.loads(bundle[prefix + attempt['result']])
                    archive_key = metadata['archive_digest']
                    archive_raw = bundle[prefix + archive_key]
                    if digest(archive_raw) != archive_key:
                        raise ValueError('archive digest mismatch')
                    record = {'metadata': metadata, 'files': []}
                    with tarfile.open(fileobj=io.BytesIO(archive_raw), mode='r:*') as archive:
                        for member in archive:
                            if not member.isfile() or member.size > 16 * 1024 * 1024:
                                raise ValueError('invalid result member')
                            content = archive.extractfile(member).read()
                            record['files'].append({'name': member.name, 'bytes': len(content), 'sha256': digest(content)})
                            if member.name.endswith('/' + task + '.json') or member.name == task + '.json':
                                receipt = json.loads(content)
                                (args.output / (task + '.json')).write_text(json.dumps(receipt, indent=2) + '\n')
                                record['error'] = receipt.get('error')
                                record['results'] = receipt.get('results')
                    records.append(record)
                summary[task] = records
    (args.output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    for task, records in summary.items():
        print(json.dumps({'task': task, 'attempts': [{'error': record.get('error'), 'metadata': record.get('metadata'),
              'results': {key: {k: v for k, v in value.items() if k in ('code', 'stderr', 'stdout', 'seconds')}
                          for key, value in record.get('results', {}).items()}} for record in records]}), flush=True)


if __name__ == '__main__':
    main()
