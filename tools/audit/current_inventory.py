"""Inventory the current text corpus without consulting Git or frozen inputs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys


_DOCUMENT_SUFFIXES = frozenset({
    ".md", ".markdown", ".mdown", ".mkd", ".mkdn", ".mdx", ".mdc",
    ".rst", ".adoc", ".asciidoc", ".txt", ".text",
})
_RULE_SUFFIXES = frozenset({".rule", ".rules", ".instructions", ".prompt"})
_RULE_NAMES = frozenset({".cursorrules", ".clinerules", ".windsurfrules", ".roomodes"})
_TEXT_DIRS = frozenset({
    "agent", "agents", "skill", "skills", "rule", "rules", "command",
    "commands", "instructions", "prompts", "cursorrules", "clinerules",
})
_REFERENCE_SUFFIXES = frozenset({".json", ".jsonc", ".yaml", ".yml", ".toml", ".xml"})
_PRUNED_DIRS = frozenset({
    ".git", ".hg", ".svn", ".omc", "node_modules", "bower_components", "vendor",
    "third_party", "third-party", ".venv", "venv", "env", "__pypackages__",
    ".tox", ".nox", "__pycache__", ".pytest_cache", ".mypy_cache",
    ".ruff_cache", ".cache", "cache", "caches", ".gradle", ".yarn",
    ".pnpm-store", ".next", ".nuxt", ".svelte-kit", ".parcel-cache",
    "build", "_build", "dist", "out", "target", "bin", "obj", "coverage",
    "htmlcov", "artifact", "artifacts", "_artifacts", "evidence", "_evidence",
    "snapshot", "snapshots", "__snapshots__", ".snapshots", "_snapshots",
    ".audit-input", ".audit-work", ".reality-input", ".reality-work",
    ".audit-evidence", ".audit-artifacts", ".reality-evidence",
})
_PRIVATE_AGENT_DIRS = frozenset({
    ".claude/projects", ".claude/sessions", ".claude/history", ".claude/todos",
    ".claude/telemetry", ".cursor/chats", ".codex/sessions", ".codex/archived_sessions",
})
_SENSITIVE_NAMES = frozenset({
    ".ssh", ".aws", ".azure", ".kube", ".gnupg", ".netrc", ".npmrc", ".pypirc",
})
_SENSITIVE_SUFFIXES = frozenset({".pem", ".key", ".p12", ".pfx", ".jks", ".keystore"})
_SENSITIVE_PATTERN = (
    r"(?:^|[._-])(?:(?:credentials?|settings?|secrets?|mcp)\w*|auth|oauth|api[_-]?key)"
    r"(?:$|[._-])"
)
_REASONS = frozenset({"symlink_or_reparse_point", "pruned_directory", "sensitive_name", "non_regular"})


def _policy():
    return {
        "scope": "current filesystem, including untracked and ignored text; no Git lookup",
        "document_suffixes": sorted(_DOCUMENT_SUFFIXES),
        "rule_suffixes": sorted(_RULE_SUFFIXES),
        "rule_names_and_dot_variants": sorted(_RULE_NAMES),
        "text_directories": sorted(_TEXT_DIRS),
        "text_directory_variants": "leading dots ignored; rules-* included",
        "reference_suffixes": sorted(_REFERENCE_SUFFIXES),
        "extensionless_references": "included only beneath text directories",
        "pruned_directories_case_insensitive": sorted(_PRUNED_DIRS),
        "private_agent_directory_pairs": sorted(_PRIVATE_AGENT_DIRS),
        "sensitive_names": sorted(_SENSITIVE_NAMES),
        "sensitive_suffixes": sorted(_SENSITIVE_SUFFIXES),
        "sensitive_name_pattern": _SENSITIVE_PATTERN,
        "sensitive_prefixes": [".env", "id_rsa", "id_ed25519", "id_ecdsa"],
        "links": "never traverse; report encountered symlink/reparse paths, never targets",
        "bytes": "raw file bytes, including BOM and line endings; SHA-256",
        "units": "nonblank byte lines; unreviewed boundaries, not semantic claims",
        "classification": "unreviewed; no category assigned and no deletion permission",
    }


def _parts(value):
    if (type(value) is not str or not value or "\\" in value or ":" in value
            or any(ord(char) < 32 for char in value)):
        raise ValueError("invalid relative path")
    parts = value.split("/")
    if any(part in ("", ".", "..") or part.endswith((".", " ")) for part in parts):
        raise ValueError("noncanonical or traversing relative path")
    return parts


def _sensitive(name):
    name = name.casefold()
    return (name in _SENSITIVE_NAMES or name.startswith((".env", "id_rsa", "id_ed25519", "id_ecdsa"))
            or Path(name).suffix in _SENSITIVE_SUFFIXES
            or re.search(_SENSITIVE_PATTERN, name) is not None)


def _pruned(parts):
    names = [part.casefold() for part in parts]
    return (any(name in _PRUNED_DIRS for name in names)
            or any("/".join(names[index:index + 2]) in _PRIVATE_AGENT_DIRS
                   for index in range(len(names) - 1)))


def _candidate(parts):
    name = parts[-1].casefold()
    suffix = Path(name).suffix
    text_context = any(part.casefold().lstrip(".") in _TEXT_DIRS
                       or part.casefold().lstrip(".").startswith("rules-")
                       for part in parts[:-1])
    return (suffix in _DOCUMENT_SUFFIXES or suffix in _RULE_SUFFIXES
            or any(name == rule or name.startswith(rule + ".") for rule in _RULE_NAMES)
            or text_context and (not suffix or suffix in _REFERENCE_SUFFIXES))


def _linked(info):
    return (stat.S_ISLNK(info.st_mode)
            or bool(getattr(info, "st_file_attributes", 0)
                    & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)))


def _plain_path(path, directory=False):
    for component in [*reversed(path.parents), path]:
        info = component.lstat()
        if _linked(info):
            raise ValueError("symlink/reparse path is not allowed: " + str(component))
        if (component != path or directory) and not stat.S_ISDIR(info.st_mode):
            raise ValueError("not a directory: " + str(component))
    return info


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _read_regular(path, expected=None):
    before = path.lstat() if expected is None else expected
    if _linked(before) or not stat.S_ISREG(before.st_mode):
        raise ValueError("not a plain regular file: " + str(path))
    flags = (os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
             | getattr(os, "O_NONBLOCK", 0))
    with os.fdopen(os.open(path, flags), "rb") as source:
        opened = os.fstat(source.fileno())
        if (_linked(opened) or not stat.S_ISREG(opened.st_mode)
                or _identity(opened) != _identity(before)):
            raise ValueError("file changed before reading: " + str(path))
        raw = source.read()
        if _identity(os.fstat(source.fileno())) != _identity(opened):
            raise ValueError("file changed while reading: " + str(path))
    return raw


def scan(root):
    """Return a deterministic manifest; raise on I/O errors, never write files."""
    root = Path(os.path.abspath(os.fspath(root)))
    _plain_path(root, directory=True)
    files, excluded = [], []

    def walk(directory):
        info = directory.lstat()
        if _linked(info) or not stat.S_ISDIR(info.st_mode):
            raise ValueError("directory changed during scan: " + str(directory))
        with os.scandir(directory) as entries:
            for entry in sorted(entries, key=lambda item: item.name):
                path = directory / entry.name
                relative = path.relative_to(root).as_posix()
                parts = _parts(relative)
                info = entry.stat(follow_symlinks=False)
                reason = None
                if _linked(info):
                    reason = "symlink_or_reparse_point"
                elif any(_sensitive(part) for part in parts):
                    reason = "sensitive_name"
                elif stat.S_ISDIR(info.st_mode):
                    if _pruned(parts):
                        reason = "pruned_directory"
                    else:
                        walk(path)
                elif not stat.S_ISREG(info.st_mode):
                    reason = "non_regular"
                elif _candidate(parts):
                    raw = _read_regular(path, info)
                    files.append({
                        "path": relative, "bytes": len(raw),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                        "units": [{"line": number, "status": "unreviewed"}
                                  for number, line in enumerate(raw.splitlines(), 1) if line.strip()],
                    })
                if reason:
                    excluded.append({"path": relative, "reason": reason})

    walk(root)
    return {"schema": 1, "policy": _policy(),
            "files": sorted(files, key=lambda item: item["path"]),
            "excluded": sorted(excluded, key=lambda item: item["path"])}


def _records(items, fields):
    if type(items) is not list:
        raise ValueError("manifest entries must be lists")
    result, paths = {}, []
    for item in items:
        if type(item) is not dict or set(item) != fields:
            raise ValueError("invalid manifest entry fields")
        _parts(item["path"])
        paths.append(item["path"])
        result[item["path"]] = item
    if paths != sorted(set(paths)):
        raise ValueError("manifest paths must be unique and sorted")
    return result


def _checked(document):
    if type(document) is not dict or set(document) != {"schema", "policy", "files", "excluded"}:
        raise ValueError("invalid manifest fields")
    if type(document["schema"]) is not int or document["schema"] != 1:
        raise ValueError("unsupported manifest schema")
    if document["policy"] != _policy():
        raise ValueError("manifest policy changed; explicitly create a new baseline")
    files = _records(document["files"], {"path", "bytes", "sha256", "units"})
    excluded = _records(document["excluded"], {"path", "reason"})
    if files.keys() & excluded.keys():
        raise ValueError("path is both included and excluded")
    for path, item in files.items():
        parts = _parts(path)
        if any(_sensitive(part) for part in parts) or _pruned(parts[:-1]) or not _candidate(parts):
            raise ValueError("file path violates inventory policy")
        if type(item["bytes"]) is not int or item["bytes"] < 0:
            raise ValueError("invalid byte size")
        if type(item["sha256"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"]):
            raise ValueError("invalid SHA-256")
        if type(item["units"]) is not list:
            raise ValueError("invalid unreviewed units")
        previous = 0
        for unit in item["units"]:
            if (type(unit) is not dict or set(unit) != {"line", "status"}
                    or type(unit["line"]) is not int
                    or not previous < unit["line"] <= item["bytes"]
                    or unit["status"] != "unreviewed"):
                raise ValueError("units must be ordered, unreviewed line candidates")
            previous = unit["line"]
    for item in excluded.values():
        if type(item["reason"]) is not str or item["reason"] not in _REASONS:
            raise ValueError("invalid exclusion reason")
    return files, excluded


def validate(manifest, current):
    """Compare a saved manifest with scan(root); return drift, raise on invalid metadata."""
    before, before_excluded = _checked(manifest)
    after, after_excluded = _checked(current)
    problems = []
    for path in sorted(before.keys() | after.keys()):
        if path not in before:
            problems.append("missing from manifest: " + path)
        elif path not in after:
            problems.append("deleted: " + path)
        elif before[path] != after[path]:
            problems.append("changed: " + path)
    if before_excluded != after_excluded:
        problems.append("excluded paths or reasons changed")
    return problems


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key: " + key)
        result[key] = value
    return result


def _manifest_path(root, name):
    path = Path(name)
    relative = path.relative_to(root).as_posix() if path.is_absolute() else name
    parts = _parts(relative)
    if (any(_sensitive(part) for part in parts) or _pruned(parts[:-1])
            or Path(parts[-1]).suffix.casefold() != ".json" or _candidate(parts)):
        raise ValueError("manifest must be a non-sensitive JSON path outside the text corpus")
    path = root.joinpath(*parts)
    _plain_path(path.parent, directory=True)
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=str(Path(__file__).absolute().parents[2]))
    parser.add_argument("--summary", action="store_true", help="omit line-unit records from --scan output")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--scan", action="store_true", help="emit the current corpus without writing a baseline")
    mode.add_argument("--write", metavar="NEW_MANIFEST", help="create, never overwrite, a baseline")
    mode.add_argument("--check", metavar="MANIFEST", help="check drift without writing anything")
    args = parser.parse_args(argv)
    try:
        root = Path(os.path.abspath(args.root))
        if args.summary and not args.scan:
            raise ValueError("--summary requires --scan")
        if args.scan:
            current = scan(root)
            if args.summary:
                current = {"schema": 1, "scope": current["policy"]["scope"],
                           "classification": current["policy"]["classification"],
                           "files": [{key: item[key] for key in ("path", "bytes", "sha256")} for item in current["files"]],
                           "unreviewed_lines": sum(len(item["units"]) for item in current["files"]),
                           "excluded": current["excluded"]}
            print(json.dumps(current, sort_keys=True, ensure_ascii=True, indent=2 if args.summary else None))
            return 0
        path = _manifest_path(root, args.check or args.write)
        if args.check:
            baseline = json.loads(_read_regular(path).decode("utf-8"), object_pairs_hook=_unique_object)
            _checked(baseline)
        current = scan(root)
        if args.check:
            problems = validate(baseline, current)
            for problem in problems:
                print(problem, file=sys.stderr)
            if problems:
                return 1
            print("checked", len(current["files"]), "files")
        else:
            raw = (json.dumps(current, indent=2, ensure_ascii=True) + "\n").encode("utf-8")
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
            with os.fdopen(os.open(path, flags, 0o600), "wb") as output:
                output.write(raw)
            print("wrote", len(current["files"]), "files")
        return 0
    except (OSError, ValueError) as error:
        print("current-inventory:", error, file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
