"""Produce a line-addressable claim ledger, including explicit uncertainty."""
import collections
import hashlib
import json
from pathlib import Path
import re

from common import ROOT
from restore_inputs import restore

DOC_ROOT = ROOT / ".audit-input/original"

GATE_MATCHES = [
    (r"gofmt|go fmt", "formatting", "tools/contracts/main.go"),
    (r"stdlib.only|standard.library.only|zero.external.dependencies|no.external.dependencies", "stdlib-only", "tools/contracts/main.go"),
    (r"go vet", "vet", "tools/audit/run.py:check"),
    (r"go test.*race|race.detector", "race", "tools/audit/run.py:check"),
    (r"go build", "build", "tools/audit/run.py:check"),
    (r"public.api.*stable|backward.compatib", "public-api", "tools/contracts/main.go"),
]


def units(text):
    block = []
    start = 0
    fence = False
    for number, line in enumerate(text.splitlines(), 1):
        if line.strip().startswith("```"):
            if not fence and block:
                yield start, "paragraph", "\n".join(block)
                block = []
            if not block:
                start = number
            block.append(line)
            fence = not fence
            if not fence:
                yield start, "code", "\n".join(block)
                block = []
            continue
        if fence:
            block.append(line)
            continue
        if not line.strip() or re.match(r"^\s*#{1,6}\s|^\s*[-*_]{3,}\s*$|^\s*\|?\s*:?-{3}", line):
            if block:
                yield start, "paragraph", "\n".join(block)
                block = []
            continue
        if re.match(r"^\s*(?:[-*+]\s|\d+[.)]\s|\|)", line):
            if block:
                yield start, "paragraph", "\n".join(block)
                block = []
            yield number, "item", line
        else:
            if not block:
                start = number
            block.append(line)
    if block:
        yield start, "paragraph", "\n".join(block)


def classify(text, kind, name):
    for pattern, rule, evidence in GATE_MATCHES:
        if re.search(pattern, text, re.I):
            return "mechanically_enforceable", "lexical_gate_match_requires_semantic_review", rule, evidence
    if "ms-offload" in text or "ms-pull" in text or "cluster" in text and name in ["AGENTS.md", "CLAUDE.md", "GEMINI.md", ".clinerules"]:
        return "irreducible_judgment", "user_required_environment_routing", None, None
    if kind == "code" or re.search(r"(?:pkg/runtime/|func |type \w+ struct|\.go\b)", text):
        return "restates_code_or_types", "candidate_requires_source_review", None, None
    if re.search(r"must|shall|never|always|>=|<=|\bguarantee|\btimeout|\bdeterministic|\bimmutable|\bbounded", text, re.I):
        return "mechanically_enforceable", "candidate_no_matching_enforcement_yet", None, None
    return "irreducible_judgment", "candidate_requires_judgment_or_measurement", None, None


def main():
    if not DOC_ROOT.is_dir():
        restore()
    files, claims = [], []
    reviewed = {rule["id"]: rule for rule in json.loads((ROOT / "audit/rule-map.json").read_text())["rules"]}
    for file in sorted(DOC_ROOT.rglob("*")):
        if not file.is_file():
            continue
        name = file.relative_to(DOC_ROOT).as_posix()
        raw = file.read_bytes()
        text = raw.decode("utf-8-sig")
        entries = []
        for line, kind, claim in units(text):
            category, status, rule, evidence = classify(claim, kind, name)
            entry = dict(id=f"{name}:{line}", path=name, line=line, kind=kind, bytes=len(claim.encode()), sha256=hashlib.sha256(claim.encode()).hexdigest(), category=category, status=status, excerpt=claim[:240])
            if entry["id"] in reviewed:
                if entry["sha256"] != reviewed[entry["id"]]["sha256"]:
                    raise ValueError("reviewed claim changed")
                entry["status"] = "reviewed_enforcement_with_limits"
            if rule:
                entry.update(rule=rule, replacement=evidence)
            claims.append(entry)
            entries.append(entry)
        current = (ROOT / name).read_bytes() if (ROOT / name).is_file() else None
        files.append(dict(current_bytes=len(current) if current is not None else 0, current_sha256=hashlib.sha256(current).hexdigest() if current is not None else None, path=name, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest(), claims=len(entries), categories=dict(collections.Counter(c["category"] for c in entries)), skill=file.name.upper() == "SKILL.MD", current_exists=(ROOT / name).is_file()))
    report = dict(schema=1, scope="all original markdown, agent rules and repository skills; excludes ignored private agent session metadata", segmentation="paragraph, list item, table row, or fenced block; not a claim of semantic completeness", classification="conservative lexical triage; candidate labels are explicitly NOT proof that prose is redundant or enforced", files=files, totals=dict(files=len(files), bytes=sum(f["bytes"] for f in files), claims=len(claims), categories=dict(collections.Counter(c["category"] for c in claims))))
    previous_file = ROOT / "audit/inventory.json"
    if previous_file.is_file():
        previous = json.loads(previous_file.read_text())
        if "auxiliary_metadata" in previous:
            report["auxiliary_metadata"] = previous["auxiliary_metadata"]
    report["reviewed_rules"] = "audit/rule-map.json"
    report["reviewed_enforcement_claims"] = len(reviewed)
    report["totals"]["current_original_document_bytes"] = sum(f["current_bytes"] for f in files)
    report["totals"]["original_prose_bytes_removed"] = report["totals"]["bytes"] - report["totals"]["current_original_document_bytes"]
    (ROOT / "audit/inventory.json").write_text(json.dumps(report, indent=2) + "\n")
    (ROOT / "audit/claims.jsonl").write_text("".join(json.dumps(c, ensure_ascii=False) + "\n" for c in claims))
    print(json.dumps(report["totals"]), flush=True)


if __name__ == "__main__":
    main()
