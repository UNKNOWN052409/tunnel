"""Restore frozen inputs from compact evidence archives, never into working source."""
import base64
import gzip
import hashlib
import json
from pathlib import Path

from common import ROOT


def restore():
    manifest = []
    for archive, subdirectory in [("original-text.json.gz", "original"), ("baseline-source.json.gz", "baseline")]:
        archive_path = ROOT / "audit" / archive
        raw_archive = archive_path.read_bytes()
        snapshots = json.loads((ROOT / "audit/snapshots.json").read_text())
        expected = snapshots["files"]["audit/" + archive]["sha256"]
        if hashlib.sha256(raw_archive).hexdigest() != expected:
            raise ValueError("frozen input archive changed: " + archive)
        content = json.loads(gzip.decompress(raw_archive))
        target = ROOT / ".audit-input" / subdirectory
        for name, encoded in content["files"].items():
            file = (target / name).resolve()
            if not file.is_relative_to(target.resolve()) or ".git" in file.relative_to(target).parts:
                raise ValueError("invalid frozen input path")
            raw = base64.b64decode(encoded, validate=True)
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(raw)
            manifest.append(dict(path=name, bytes=len(raw)))
            if subdirectory == "original":
                baseline_file = ROOT / ".audit-input/baseline" / name
                baseline_file.parent.mkdir(parents=True, exist_ok=True)
                baseline_file.write_bytes(raw)
    (ROOT / ".audit-input/source-files.json").write_text(json.dumps(sorted(manifest, key=lambda f: f["path"])))
    return len(manifest)


if __name__ == "__main__":
    print(json.dumps({"restored_files": restore()}))
