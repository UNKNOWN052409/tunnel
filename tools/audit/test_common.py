"""Portable, fail-closed extraction probes; no network or installed toolchain needed."""
import io
import os
from pathlib import Path
import stat
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from common import extract_go_archive


class GoArchiveProperties(unittest.TestCase):
    def archive(self, entries):
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode="w") as output:
            for name, kind in entries:
                member = tarfile.TarInfo(name)
                member.type = kind
                member.mode = 0o755
                payload = b"toolchain" if kind == tarfile.REGTYPE else b""
                member.size = len(payload)
                if kind in (tarfile.SYMTYPE, tarfile.LNKTYPE):
                    member.linkname = "../outside"
                output.addfile(member, io.BytesIO(payload))
        data.seek(0)
        return tarfile.open(fileobj=data, mode="r:")

    def test_regular_go_tree_and_executable_mode_without_extractall(self):
        with tempfile.TemporaryDirectory() as directory, self.archive([
                ("go", tarfile.DIRTYPE), ("go/bin/go", tarfile.REGTYPE)]) as archive:
            with patch.object(archive, "extractall", side_effect=AssertionError("nonportable API")):
                extract_go_archive(archive, directory)
            binary = Path(directory) / "go/bin/go"
            self.assertEqual(binary.read_bytes(), b"toolchain")
            self.assertTrue(binary.stat().st_mode & stat.S_IXUSR)

    def test_unsafe_names_rejected_before_any_write(self):
        for name in ("/go/escape", "../go/escape", "go/../escape", "go/./escape",
                     "go//escape", "other/bin/go", "go\\escape", "go/C:/escape"):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                with self.archive([("go/good", tarfile.REGTYPE), (name, tarfile.REGTYPE)]) as archive:
                    with self.assertRaises(ValueError):
                        extract_go_archive(archive, directory)
                self.assertEqual(list(Path(directory).iterdir()), [])

    def test_links_special_files_and_duplicate_names_rejected(self):
        for kind in (tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.CHRTYPE):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                with self.archive([("go/bad", kind)]) as archive:
                    with self.assertRaises(ValueError):
                        extract_go_archive(archive, directory)
                self.assertEqual(list(Path(directory).iterdir()), [])
        with tempfile.TemporaryDirectory() as directory:
            with self.archive([("go/file", tarfile.REGTYPE)] * 2) as archive:
                with self.assertRaises(ValueError):
                    extract_go_archive(archive, directory)

    def test_existing_files_not_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "go/file"
            target.parent.mkdir()
            target.write_bytes(b"preserved")
            with self.archive([("go/file", tarfile.REGTYPE)]) as archive:
                with self.assertRaises(FileExistsError):
                    extract_go_archive(archive, directory)
            self.assertEqual(target.read_bytes(), b"preserved")

    @unittest.skipUnless(hasattr(os, "symlink"), "symlink unavailable")
    def test_existing_parent_symlink_cannot_escape(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            (Path(directory) / "go").symlink_to(outside, target_is_directory=True)
            with self.archive([("go/file", tarfile.REGTYPE)]) as archive:
                with self.assertRaises(ValueError):
                    extract_go_archive(archive, directory)
            self.assertEqual(list(Path(outside).iterdir()), [])

    def test_resource_bounds_and_negative_sizes_precede_writes(self):
        for count, size in ((100001, 0), (1, 1024 * 1024 * 1024 + 1), (1, -1)):
            with self.subTest(count=count, size=size), tempfile.TemporaryDirectory() as directory:
                member = tarfile.TarInfo("go/file")
                member.size = size
                class MetadataOnly:
                    def getmembers(self):
                        return [member] * count
                with self.assertRaises(ValueError):
                    extract_go_archive(MetadataOnly(), directory)
                self.assertEqual(list(Path(directory).iterdir()), [])


if __name__ == "__main__":
    unittest.main()
