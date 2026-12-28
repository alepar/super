#!/usr/bin/env bash
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
git -C "$repo" archive "${1:-HEAD}" skills | python3 -c '
from pathlib import PurePosixPath
import re
import sys
import tarfile

rosters = {
    "super": {"SKILL.md", "workflow-checks.md", "agents/openai.yaml"},
    "super-eval": {"SKILL.md", "agents/openai.yaml"},
    "super-optimize": {"SKILL.md", "agents/openai.yaml"},
    "super-feedback": {"SKILL.md", "analyst-prompt.md", "report-template.md", "agents/openai.yaml"},
}
expected_all = {
    PurePosixPath("skills") / skill / rel
    for skill, rels in rosters.items()
    for rel in rels
}

with tarfile.open(fileobj=sys.stdin.buffer, mode="r|") as archive:
    files = {
        PurePosixPath(member.name): archive.extractfile(member).read().decode()
        for member in archive if member.isfile()
    }

assert files.keys() == expected_all, f"unexpected skills payload: {sorted(map(str, files))}"

for skill, rels in rosters.items():
    root = PurePosixPath("skills") / skill
    entry = root / "SKILL.md"
    metadata = root / "agents/openai.yaml"
    assert re.search(rf"^name: {re.escape(skill)}$", files[entry], re.M), f"{skill}: incorrect skill trigger"
    assert re.search(r"^description: Use when .+$", files[entry], re.M), f"{skill}: missing single-line usage description"
    assert re.search(rf"\${re.escape(skill)}(?![\w-])", files[metadata]), f"{skill}: incorrect Codex invocation"
    for rel in sorted(rels):
        if not rel.endswith(".md"):
            continue
        path = root / rel
        prose = re.sub(r"`[^`\n]+`", "", files[path])
        for target in re.findall(r"\]\(([^)]+)\)", prose):
            assert path.parent / target in files, f"{path}: archive is missing {target}"

assert "github.com/alepar/super" in files[PurePosixPath("skills/super/SKILL.md")], "super: missing github.com/alepar/super"
assert "alepar/super" in files[PurePosixPath("skills/super-feedback/SKILL.md")], "super-feedback: missing alepar/super"
assert "github.com/alepar/super" in files[PurePosixPath("skills/super-feedback/SKILL.md")], "super-feedback: missing github.com/alepar/super"
'
