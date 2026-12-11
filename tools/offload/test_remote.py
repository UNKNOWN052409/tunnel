"""Remote helper contracts. Run on the cluster, not the Windows host."""
import base64
import importlib.util
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

spec = importlib.util.spec_from_file_location('offload_remote', Path(__file__).with_name('ms-offload-remote.py'))
R = importlib.util.module_from_spec(spec)
spec.loader.exec_module(R)


class SnapshotContracts(unittest.TestCase):
    def test_clean_snapshot_is_exact_and_preserves_utf8(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw = 'quotes " $HOME λ中文\n'.encode()
            archive = root / 'input.tar.gz'
            with tarfile.open(archive, 'w:gz') as output:
                member = tarfile.TarInfo('./doc.md')
                member.size = len(raw)
                output.addfile(member, io.BytesIO(raw))
            import hashlib
            records = [{'path': 'doc.md', 'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}]
            R.extract_source(archive, root / 'fresh', records)
            self.assertEqual((root / 'fresh/doc.md').read_bytes(), raw)
            (root / 'fresh/stale.md').write_bytes(b'stale')
            with self.assertRaisesRegex(ValueError, 'unexpected snapshot'):
                R.verify_tree(root / 'fresh', records)

    def test_archive_links_traversal_duplicates_and_hash_changes_fail(self):
        import hashlib
        record = [{'path': 'safe.md', 'bytes': 1, 'sha256': hashlib.sha256(b'x').hexdigest()}]
        for name, kind, content in [('../escape', tarfile.REGTYPE, b'x'), ('safe.md', tarfile.SYMTYPE, b''),
                                    ('safe.md', tarfile.REGTYPE, b'y')]:
            with self.subTest(name=name, kind=kind), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with tarfile.open(root / 'input.tar.gz', 'w:gz') as output:
                    member = tarfile.TarInfo(name)
                    member.type, member.size = kind, len(content)
                    output.addfile(member, io.BytesIO(content))
                with self.assertRaises(ValueError):
                    R.extract_source(root / 'input.tar.gz', root / 'work', record)

    def test_pack_rejects_traversal_and_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'safe').write_bytes(b'content')
            for name in ('../outside', '/etc/passwd', 'a//b', 'C:/bad', 'a\\b'):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    R.pack_local(root, [name], root / 'out.zip')
            (root / 'link').symlink_to(root / 'safe')
            with self.assertRaises(ValueError):
                R.pack_local(root, ['link'], root / 'out.zip')

    def test_pack_contains_only_requested_regular_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'artifacts').mkdir()
            (root / 'artifacts/a.txt').write_bytes(b'artifact')
            (root / 'private').write_bytes(b'not requested')
            packed = R.pack_local(root, ['artifacts'], root / 'out.zip')
            self.assertEqual(packed['files'], 1)
            with zipfile.ZipFile(root / 'out.zip') as archive:
                self.assertEqual(archive.namelist(), ['artifacts/a.txt'])
                self.assertEqual(archive.read('artifacts/a.txt'), b'artifact')

    def test_unprivileged_worker_does_not_stat_private_head_scheduler(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(R.os, 'access', return_value=False), \
                    patch.object(R.Path, 'is_file', side_effect=PermissionError('private head path')):
                env = R.command_env(Path(directory), 'printf worker')
                self.assertEqual(env['MSCOMPUTE_NO_TUI'], '1')
                with self.assertRaisesRegex(ValueError, 'native Rust scheduler'):
                    R.command_env(Path(directory), 'msc rs status')

    def test_real_command_preserves_arguments_and_exit_code(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            # A trusted probe without any shell-sensitive content supplied by a file.
            command = "python3 -I -c 'import sys; assert sys.argv[1] == \"space $value\"; sys.exit(23)' 'space $value'"
            payload = {'run_id': 'a' * 32, 'source_digest': 'b' * 64,
                       'command_b64': base64.b64encode(command.encode()).decode()}
            self.assertEqual(R.execute_local(payload, root, root), 23)
            value = json.loads((root / 'receipt.json').read_text())
            self.assertEqual(value['status'], 'completed')
            self.assertEqual(value['exit_code'], 23)


if __name__ == '__main__':
    unittest.main()
