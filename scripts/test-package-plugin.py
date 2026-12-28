#!/usr/bin/env python3
"""Verify that the native catalogs and ZIP agree on the lightweight plugin payload."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import zipfile

USER_HOME = re.compile(rb"/(?:var/home|home|Users)/[A-Za-z][A-Za-z0-9_.-]+")
KEY_PREFIX = b"sk-or-" + b"v1-"

repo = Path(__file__).resolve().parents[1]
ref = sys.argv[1] if len(sys.argv) == 2 else "HEAD"
with tempfile.TemporaryDirectory(prefix=".test-package-", dir=repo) as scratch:
    output = Path(scratch) / "release"
    repeat = Path(scratch) / "repeat"
    for dest in (output, repeat):
        subprocess.run([sys.executable, repo / "scripts/package-plugin.py",
                        "--ref", ref, "--output", dest], check=True)
    market = output / "marketplace"
    location = "./plugins/super"
    plugin = market / location
    claude = json.loads((market / ".claude-plugin/marketplace.json").read_text())
    codex = json.loads((market / ".agents/plugins/marketplace.json").read_text())
    assert claude["name"] == codex["name"] == "super"
    assert claude["plugins"][0]["name"] == codex["plugins"][0]["name"] == "super"
    assert claude["plugins"][0]["source"] == location
    assert codex["plugins"][0]["source"] == {"source": "local", "path": location}
    release = json.loads((plugin / "release.json").read_text())
    # The staged manifests and both transports must omit workshop history and private data.
    commit = subprocess.check_output(["git", "rev-parse", f"{ref}^{{commit}}"],
                                     cwd=repo, text=True).strip()
    assert set(release) == {
        "name", "version", "engine_module", "engine_version", "payload_sha256", "files"}
    assert release["name"] == "super"
    assert release["engine_module"] == "github.com/alepar/super"
    assert release["engine_version"] == f'v{release["version"]}'
    assert release["payload_sha256"] == hashlib.sha256(
        json.dumps(release["files"], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert (plugin / "README.md").is_file()
    assert (plugin / "LICENSE-APACHE").is_file() and (plugin / "LICENSE-MIT").is_file()
    for path in market.rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            assert commit.encode() not in data, path
            assert not USER_HOME.search(data), path
            assert KEY_PREFIX not in data, path
    files = set(release["files"])
    assert not any(f.endswith(".go") or f.startswith("docs/proposals/") for f in files)
    for skill in ("super", "super-eval", "super-optimize", "super-feedback"):
        assert f"skills/{skill}/SKILL.md" in files

    expected = subprocess.check_output(
        ["git", "show", f"{ref}:packaging/payload-files.txt"], cwd=repo, text=True)
    assert files == set(expected.splitlines())
    assert {p.relative_to(plugin).as_posix() for p in plugin.rglob("*") if p.is_file()} == files | {
        ".claude-plugin/plugin.json", ".codex-plugin/plugin.json", "release.json"}
    assert json.loads((plugin / ".claude-plugin/plugin.json").read_text())["version"] == release["version"]
    assert json.loads((plugin / ".codex-plugin/plugin.json").read_text())["version"] == release["version"]

    zip_path = output / f'super-{release["version"]}-codex.zip'
    assert zip_path.read_bytes() == (repeat / zip_path.name).read_bytes()
    with zipfile.ZipFile(zip_path) as archive:
        assert set(archive.namelist()) == files | {".codex-plugin/plugin.json", "release.json"}
        assert json.loads(archive.read(".codex-plugin/plugin.json"))["version"] == release["version"]
        for file, digest in release["files"].items():
            content = (plugin / file).read_bytes()
            assert content == archive.read(file)
            assert hashlib.sha256(content).hexdigest() == digest

    # The root catalogs install the staged tree from its orphan release tag.
    clone = Path(scratch) / "clone"
    subprocess.run(["git", "clone", "-q", "--shared", "--no-tags", "--no-checkout", repo, clone], check=True)
    (clone / "scripts").mkdir()
    (clone / "scripts/package-plugin.py").write_bytes((repo / "scripts/package-plugin.py").read_bytes())
    for mode in ("--catalogs", "--publish-ref", "--publish-ref"):
        subprocess.run([sys.executable, clone / "scripts/package-plugin.py", "--ref", commit, mode],
                       check=True, stdout=subprocess.DEVNULL)
    tag = f'plugin-v{release["version"]}'

    def log(fmt, rev):
        return subprocess.check_output(["git", "-C", clone, "log", "-1", f"--format={fmt}", rev], text=True)

    release_identity = "super release <release@super.invalid>"
    assert log("%an <%ae>|%cn <%ce>", tag).strip() == f"{release_identity}|{release_identity}"
    assert log("%ad %cd", tag) == log("%ad %cd", commit)
    tagged = Path(scratch) / "tagged"
    tagged.mkdir()
    subprocess.run(f'git -C "{clone}" archive {tag} | tar -x -C "{tagged}"', shell=True, check=True)
    assert {p.relative_to(tagged).as_posix(): p.read_bytes() for p in tagged.rglob("*") if p.is_file()} == {
        f"{location[2:]}/{p.relative_to(plugin).as_posix()}": p.read_bytes()
        for p in plugin.rglob("*") if p.is_file()}
    subprocess.run(["git", "-C", clone, "tag", "-f", tag, commit], stdout=subprocess.DEVNULL, check=True)
    result = subprocess.run([sys.executable, clone / "scripts/package-plugin.py", "--ref", commit,
                             "--publish-ref"], capture_output=True, text=True)
    assert result.returncode != 0 and "different plugin tree" in result.stderr, result.stderr
    for name in (".codex-plugin/plugin.json", ".claude-plugin/plugin.json"):
        manifest = subprocess.check_output(["git", "show", f"{commit}:{name}"], cwd=repo)
        parsed = json.loads(manifest)
        assert parsed["name"] == "super" and parsed["version"] == release["version"], name
        assert manifest == (plugin / name).read_bytes(), f"{name} differs from staged manifest"
    for name in (".claude-plugin/marketplace.json", ".agents/plugins/marketplace.json"):
        committed = subprocess.run(["git", "show", f"{commit}:{name}"], cwd=repo, capture_output=True)
        if committed.returncode == 0:
            assert committed.stdout == (clone / name).read_bytes(), f"{name} is stale; rerun --catalogs"
            assert tag in committed.stdout.decode(), name
    if not os.environ.get("SW_PACKAGE_TEST_NESTED"):
        # A published tag for this version with a different payload must not fail the gate.
        tagged_repo = Path(scratch) / "tagged-repo"
        subprocess.run(["git", "clone", "-q", "--shared", "--no-checkout", repo, tagged_repo], check=True)
        subprocess.run(["git", "-C", tagged_repo, "tag", "-f", tag, commit],
                       check=True, stdout=subprocess.DEVNULL)
        (tagged_repo / "scripts").mkdir()
        for script in ("package-plugin.py", "test-package-plugin.py"):
            (tagged_repo / "scripts" / script).write_bytes((repo / "scripts" / script).read_bytes())
        subprocess.run([sys.executable, tagged_repo / "scripts/test-package-plugin.py", commit],
                       check=True, stdout=subprocess.DEVNULL,
                       env={**os.environ, "SW_PACKAGE_TEST_NESTED": "1"})
print("Lightweight plugin payload, manifests, reproducible ZIP and release tag verified.")
