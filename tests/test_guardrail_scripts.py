"""Guardrails tested only with temporary repositories and fake systemd tools."""

from __future__ import annotations

from copy import deepcopy
import importlib.util
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import zlib

import pytest

ROOT = Path(__file__).resolve().parents[1]
SECRET_SCRIPT = ROOT / "scripts" / "check_secret_artifacts.py"
ISOLATION_SCRIPT = ROOT / "scripts" / "prove_isolation.py"
INSTALL_SCRIPT = ROOT / "scripts" / "install-guardrail-hooks.sh"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


secret_gate = _load("guardrail_secret_gate", SECRET_SCRIPT)
isolation = _load("guardrail_isolation", ISOLATION_SCRIPT)


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        text=True,
        capture_output=True,
        check=True,
    )


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir(parents=True)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "fixture@example.invalid")
    _git(repo, "config", "user.name", "Fixture")
    (repo / "README.md").write_text("# Ordinary project\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    return repo


def _gate(repo: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SECRET_SCRIPT), "--git-root", str(repo)],
        text=True,
        capture_output=True,
        check=False,
    )


def _fixture_config(tmp_path: Path, units: list[str] | None = None) -> Path:
    text_units = units or ["nim-router.service", "nim-playground@.service"]
    data = {
        "root": str(tmp_path / "production"),
        "components": {
            "text": {"current_link": "current/text", "units": text_units},
            "images": {
                "current_link": "current/images",
                "units": ["nim-image-frontend.service"],
                "operations_units": ["nim-image-monitor.timer"],
            },
            "monitor": {
                "current_link": "current/monitor",
                "unit": "ttft-egress-monitor.service",
            },
        },
    }
    path = tmp_path / "deployment.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def _unit_properties(name: str, pid: str = "0") -> str:
    return (
        f"Id={name}\nMainPID={pid}\n"
        "ExecMainStartTimestamp=Wed 2026-12-02 01:02:03 UTC\n"
        "ActiveState=inactive\nUnitFileState=disabled\n"
        "InvocationID=0123456789abcdef0123456789abcdef\n"
    )


class FakeSystem:
    """A runner that accepts read-only commands and no production filesystem."""

    def __init__(self) -> None:
        self.commands: list[list[str]] = []
        self.pids = {"nim-router.service": "123"}
        self.journal_entries: list[dict] = []

    def run(self, args: list[str], *, check: bool = False, **kwargs: object):
        self.commands.append(list(args))
        assert args[1:2] == ["--user"]
        if args[0] == "systemctl" and args[2] == "list-unit-files":
            return subprocess.CompletedProcess(
                args, 0, "nim-playground@.service disabled\n", ""
            )
        if args[0] == "systemctl" and args[2] == "list-units":
            return subprocess.CompletedProcess(
                args, 0, "nim-playground@ph01.service loaded inactive dead service\n", ""
            )
        if args[0] == "systemctl" and args[2] == "show":
            name = args[3]
            return subprocess.CompletedProcess(
                args, 0, _unit_properties(name, self.pids.get(name, "0")), ""
            )
        if args[0] == "journalctl":
            text = "\n".join(json.dumps(entry) for entry in self.journal_entries) + "\n"
            return subprocess.CompletedProcess(args, 0, text, "")
        raise AssertionError(f"unexpected command: {args}")


def _snapshot(tmp_path: Path, fake: FakeSystem):
    config = _fixture_config(tmp_path)
    return isolation.collect_snapshot(
        config,
        runner=fake,
        unit_dir=tmp_path / "units",
    )


def test_secret_paths_staged_unstaged_and_untracked(tmp_path: Path) -> None:
    cases = (
        ("staged", "router.env", "API_KEY=example\n"),
        ("unstaged", "runtime/.env", ""),
        ("untracked", "local.secret", ""),
    )
    for source, name, content in cases:
        repo = _repo(tmp_path / source)
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        if source == "staged":
            _git(repo, "add", name)
        if source == "unstaged":
            _git(repo, "add", name)
            path.write_text("changed\n", encoding="utf-8")
        result = _gate(repo)
        assert result.returncode == 1, (source, result.stdout, result.stderr)
        assert f"{name} [{source}]" in result.stderr
        assert "example\n" not in result.stderr


def test_probe_key_and_unreviewable_binary_fail_closed(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    (repo / "probe.env").write_text("NIM_MONITOR_PROBE_KEY=not-a-real-production-key\n")
    result = _gate(repo)
    assert result.returncode == 1
    assert "not-a-real-production-key" not in result.stdout + result.stderr
    (repo / "probe.env").unlink()
    (repo / "blob.bin").write_bytes(b"binary\0unscanned")
    result = _gate(repo)
    assert result.returncode == 1
    assert "binary-content-requires-manual-review" in result.stderr


def _png_chunk(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + kind + payload + b"\0" * 4


def test_png_metadata_credentials_and_unknown_chunks_fail_closed() -> None:
    header = _png_chunk(b"IHDR", b"\0" * 13)
    end = _png_chunk(b"IEND", b"")
    secret = b"NVIDIA_API_KEY=" + b"not-a-real" + b"-review-sentinel-value\n"
    frames = (
        (b"tEXt", b"comment\0" + secret),
        (b"zTXt", b"comment\0\0" + zlib.compress(secret)),
        (b"iTXt", b"comment\0\0\0en\0note\0" + secret),
        (b"iTXt", b"comment\0\1\0en\0note\0" + zlib.compress(secret)),
    )
    for kind, payload in frames:
        assert secret_gate._binary_is_metadata_only(
            b"\x89PNG\r\n\x1a\n" + header + _png_chunk(kind, payload) + end
        ) is False
    private = (b"-----BEGIN " + secret_gate._PRIVATE_KEY_MARKERS[0].split("BEGIN ", 1)[-1].encode() + b"\nsynthetic\n")
    assert secret_gate._binary_is_metadata_only(
        b"\x89PNG\r\n\x1a\n" + header + _png_chunk(b"iTXt", b"comment\0\0\0en\0note\0" + private) + end
    ) is False
    assert secret_gate._binary_is_metadata_only(
        b"\x89PNG\r\n\x1a\n" + header + _png_chunk(b"eXIf", secret) + end
    ) is False
    latin1_secret = b"NVIDIA_API_KEY=" + b"not-a-real-latin1-value\n caf\xe9"
    assert secret_gate._binary_is_metadata_only(
        b"\x89PNG\r\n\x1a\n" + header + _png_chunk(b"tEXt", b"comment\0" + latin1_secret) + end
    ) is False
    assert secret_gate._binary_is_metadata_only(
        b"\x89PNG\r\n\x1a\n" + header + _png_chunk(b"zTXt", b"comment\0\0" + zlib.compress(b"ordinary metadata")) + end
    ) is True


def test_index_flags_and_submodules_cannot_hide_or_crash_scan(tmp_path: Path) -> None:
    for flag in ("--assume-unchanged", "--skip-worktree"):
        repo = _repo(tmp_path / flag)
        (repo / "settings.txt").write_text("NVIDIA_API_KEY=placeholder\n")
        _git(repo, "add", "settings.txt")
        _git(repo, "update-index", flag, "settings.txt")
        (repo / "settings.txt").write_text("NVIDIA_API_KEY=" + "not-a-real-index-flag-value\n")
        result = _gate(repo)
        assert result.returncode == 1
        assert "index-flag-value" not in result.stdout + result.stderr
    child = _repo(tmp_path / "child")
    (child / "child.txt").write_text("child\n")
    _git(child, "add", "child.txt")
    _git(child, "commit", "-qm", "child")
    parent = _repo(tmp_path / "parent")
    _git(parent, "-c", "protocol.file.allow=always", "submodule", "add", str(child), "vendor/child")
    result = _gate(parent)
    assert result.returncode == 1
    assert "submodule-content-not-scanned" in result.stderr


def test_staged_secret_survives_clean_worktree_and_content_is_omitted(
    tmp_path: Path,
) -> None:
    repo = _repo(tmp_path)
    path = repo / "settings.txt"
    path.write_text("NVIDIA_API_KEY=not-a-real-production-key-123\n", encoding="utf-8")
    _git(repo, "add", "settings.txt")
    path.write_text("NVIDIA_API_KEY=placeholder\n", encoding="utf-8")
    result = _gate(repo)
    assert result.returncode == 1
    assert "settings.txt [staged] credential-assignment" in result.stderr
    assert "not-a-real-production-key-123" not in result.stdout + result.stderr


def test_unstaged_new_file_is_scanned_without_staging(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    # An intent-to-add entry is not an untracked ?? status and must still be read.
    path = repo / "notes.txt"
    path.write_text("client_secret=locally-sensitive-value\n", encoding="utf-8")
    _git(repo, "add", "-N", "notes.txt")
    result = _gate(repo)
    assert result.returncode == 1
    assert "notes.txt [unstaged]" in result.stderr
    assert "locally-sensitive-value" not in result.stderr


@pytest.mark.parametrize("source", ["staged", "unstaged", "untracked"])
def test_config_image_key_rejected_even_empty_in_every_source(
    tmp_path: Path, source: str
) -> None:
    repo = _repo(tmp_path)
    path = repo / "config" / "image-api-key"
    path.parent.mkdir()
    path.write_text("", encoding="utf-8")
    if source == "staged":
        _git(repo, "add", "config/image-api-key")
    elif source == "unstaged":
        _git(repo, "add", "config/image-api-key")
        path.write_text("changed\n", encoding="utf-8")
    result = _gate(repo)
    assert result.returncode == 1
    assert f"config/image-api-key [{source}]" in result.stderr


def test_examples_test_fixtures_docs_and_ignored_files_pass(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    (repo / ".gitignore").write_text("router.env\n*.secret\n", encoding="utf-8")
    _git(repo, "add", ".gitignore")
    (repo / "router.env").write_text("NVIDIA_API_KEY=not-scanned\n", encoding="utf-8")
    (repo / "local.secret").write_text("not-scanned", encoding="utf-8")
    for name in ("deployment.example.json", ".env.example", "router.env.example"):
        (repo / name).write_text("API_KEY=example-token\n", encoding="utf-8")
    fixture = repo / "tests" / "fixtures" / "router.env"
    fixture.parent.mkdir(parents=True)
    fixture.write_text("NVIDIA_API_KEY=synthetic-fixture\n", encoding="utf-8")
    (repo / "nim_openai").mkdir()
    (repo / "nim_openai" / "tokens.py").write_text("MAX_TOKENS = 8\n", encoding="utf-8")
    result = _gate(repo)
    assert result.returncode == 0, result.stderr
    assert "router.env" not in result.stderr


def test_documented_credential_is_not_hidden_by_test_or_doc_path(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    leaked = repo / "docs" / "example.txt"
    leaked.parent.mkdir()
    leaked.write_text("NVIDIA_API_KEY=sk-live-looking-value-123456789\n")
    result = _gate(repo)
    assert result.returncode == 1
    assert "sk-live-looking-value-123456789" not in result.stdout + result.stderr


def test_private_key_content_never_printed(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    (repo / "tls.txt").write_text(
        "-----BEGIN RSA " + "PRIVATE KEY-----\nnot-real-key-material\n"
        "-----END RSA PRIVATE KEY-----\n",
        encoding="utf-8",
    )
    result = _gate(repo)
    assert result.returncode == 1
    assert "not-real-key-material" not in result.stderr
    assert "tls.txt" in result.stderr


def test_compare_rejects_incomplete_snapshot_envelopes() -> None:
    empty = {"format": "freerouter-isolation-snapshot"}
    report = isolation.compare_snapshots(empty, empty)
    assert report["status"] == "FAIL"
    assert any(change["kind"] == "incomplete_snapshot" for change in report["changes"])


def test_compare_rejects_invalid_snapshot_contract_and_types(tmp_path) -> None:
    snapshot = _snapshot(tmp_path, FakeSystem())
    for field, value in (("mode", "mutating"), ("format_version", 999), ("units", None), ("unit_files", [])):
        changed = deepcopy(snapshot)
        changed[field] = value
        report = isolation.compare_snapshots(snapshot, changed)
        assert report["status"] == "FAIL"
    broken = deepcopy(snapshot)
    broken["units"] = {"nim-router.service": None}
    assert isolation.compare_snapshots(snapshot, broken)["status"] == "FAIL"


def test_snapshot_expands_templates_and_hashes_links_without_a_service(
    tmp_path: Path,
) -> None:
    root = tmp_path / "production"
    release = root / "releases" / "one"
    release.mkdir(parents=True)
    (release / "unit").write_text("one", encoding="utf-8")
    for component in ("text", "images", "monitor"):
        (root / "current").mkdir(exist_ok=True)
        (root / "current" / component).symlink_to(Path("..") / "releases" / "one")
    units = tmp_path / "units"
    units.mkdir()
    (units / "nim-router.service").write_text("[Service]\n", encoding="utf-8")
    fake = FakeSystem()
    snapshot = _snapshot(tmp_path, fake)
    assert snapshot["production_root"]["exists"] is True
    assert snapshot["expanded_units"]["text"] == [
        "nim-playground@ph01.service",
        "nim-router.service",
    ]
    assert snapshot["units"]["nim-image-frontend.service"]["properties"]["MainPID"] == "0"
    assert snapshot["unit_files"]["nim-router.service"]["sha256"]
    assert snapshot["current_links"]["text"]["type"] == "symlink"
    assert all(command[2] in {"list-unit-files", "list-units", "show"} for command in fake.commands)


def test_compare_unchanged_snapshot_passes_and_missing_root_is_valid(
    tmp_path: Path,
) -> None:
    before = _snapshot(tmp_path, FakeSystem())
    assert before["production_root"]["exists"] is False
    after = deepcopy(before)
    after["captured_at"] = "later"
    report = isolation.compare_snapshots(before, after)
    assert report["status"] == "PASS"
    assert report["changes"] == []


@pytest.mark.parametrize(
    ("section", "key", "replacement", "kind"),
    [
        ("units", "MainPID", "999", "unit_changed"),
        ("units", "ExecMainStartTimestamp", "Thu 2026-12-03 00:00:00 UTC", "unit_changed"),
        ("units", "InvocationID", "fedcba9876543210fedcba9876543210", "unit_changed"),
        ("unit_files", "sha256", "0" * 64, "changed"),
        ("current_links", "link_target", "../releases/two", "changed"),
    ],
)
def test_compare_rejects_process_unit_file_and_link_changes(
    tmp_path: Path, section: str, key: str, replacement: str, kind: str
) -> None:
    before = _snapshot(tmp_path, FakeSystem())
    after = deepcopy(before)
    if section == "units":
        after[section]["nim-router.service"]["properties"][key] = replacement
    elif section == "unit_files":
        after[section]["nim-router.service"][key] = replacement
    else:
        after[section]["text"][key] = replacement
    report = isolation.compare_snapshots(before, after)
    assert report["status"] == "FAIL"
    assert any(change["kind"] == kind for change in report["changes"])


def test_compare_rejects_added_removed_units_and_root_presence_change(
    tmp_path: Path,
) -> None:
    before = _snapshot(tmp_path, FakeSystem())
    added = deepcopy(before)
    added["units"]["nim-new.service"] = {"properties": {}}
    assert isolation.compare_snapshots(before, added)["status"] == "FAIL"
    removed = deepcopy(before)
    del removed["units"]["nim-router.service"]
    assert isolation.compare_snapshots(before, removed)["status"] == "FAIL"
    changed_root = deepcopy(before)
    changed_root["production_root"]["exists"] = True
    assert isolation.compare_snapshots(before, changed_root)["status"] == "FAIL"


def test_compare_never_passes_incomplete_systemd_evidence(tmp_path: Path) -> None:
    before = _snapshot(tmp_path, FakeSystem())
    after = deepcopy(before)
    after["captured_at"] = "later"
    after["units"]["nim-router.service"]["query_ok"] = False
    after["units"]["nim-router.service"]["query_error"] = "manager unavailable"
    report = isolation.compare_snapshots(before, after)
    assert report["status"] == "FAIL"
    assert any(change["kind"] == "inconclusive_unit_query" for change in report["changes"])
    failed = deepcopy(before)
    failed["discovery_errors"] = ["list-units: unavailable"]
    assert isolation.compare_snapshots(before, failed)["status"] == "FAIL"


def test_private_key_is_rejected_even_below_documentation_path(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    leaked = repo / "docs" / "leaked.txt"
    leaked.parent.mkdir()
    marker = "-----BEGIN " + "PRIVATE KEY-----"
    leaked.write_text(
        marker + "\nsynthetic-test-material\n-----END PRIVATE KEY-----\n",
        encoding="utf-8",
    )
    result = _gate(repo)
    assert result.returncode == 1
    assert "synthetic-test-material" not in result.stderr


def test_snapshot_cli_uses_external_fake_systemctl_and_writes_json(
    tmp_path: Path,
) -> None:
    config = _fixture_config(tmp_path)
    units = tmp_path / "units"
    units.mkdir()
    (units / "nim-router.service").write_text("[Service]\n", encoding="utf-8")
    fake = tmp_path / "fake-systemctl.py"
    fake.write_text(
        "#!/usr/bin/env python3\n"
        "import sys\n"
        "assert sys.argv[1] == '--user'\n"
        "assert sys.argv[2] in {'list-unit-files', 'list-units', 'show'}\n"
        "if sys.argv[2] == 'list-unit-files':\n"
        "    print('nim-playground@.service disabled')\n"
        "elif sys.argv[2] == 'list-units':\n"
        "    print('nim-playground@ph01.service loaded inactive dead service')\n"
        "else:\n"
        "    print('Id=' + sys.argv[3])\n"
        "    print('MainPID=0')\n"
        "    print('ExecMainStartTimestamp=')\n"
        "    print('ActiveState=inactive')\n"
        "    print('UnitFileState=disabled')\n"
        "    print('InvocationID=')\n",
        encoding="utf-8",
    )
    fake.chmod(0o755)
    output = tmp_path / "snapshot.json"
    result = subprocess.run(
        [
            sys.executable,
            str(ISOLATION_SCRIPT),
            "snapshot",
            "--config",
            str(config),
            "--unit-dir",
            str(units),
            "--systemctl",
            str(fake),
            "--output",
            str(output),
        ],
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["status"] == "PASS"
    report = json.loads(output.read_text())
    assert report["expanded_units"]["text"] == [
        "nim-playground@ph01.service",
        "nim-router.service",
    ]
    assert report["production_root"]["exists"] is False


def test_compare_cli_writes_json_and_returns_nonzero(tmp_path: Path) -> None:
    before = _snapshot(tmp_path, FakeSystem())
    after = deepcopy(before)
    after["units"]["nim-router.service"]["properties"]["MainPID"] = "42"
    paths = []
    for name, value in (("before", before), ("after", after)):
        path = tmp_path / f"{name}.json"
        path.write_text(json.dumps(value), encoding="utf-8")
        paths.append(path)
    output = tmp_path / "comparison.json"
    result = subprocess.run(
        [
            sys.executable,
            str(ISOLATION_SCRIPT),
            "compare",
            "--before",
            str(paths[0]),
            "--after",
            str(paths[1]),
            "--output",
            str(output),
        ],
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 1
    assert json.loads(output.read_text())["status"] == "FAIL"


def test_journal_exact_unit_match_and_unrelated_messages(tmp_path: Path) -> None:
    fake = FakeSystem()
    fake.journal_entries = [
        {
            "UNIT": "nim-router.service",
            "_COMM": "systemd",
            "MESSAGE": "Started nim-router.service.",
            "__REALTIME_TIMESTAMP": "1",
        },
        {
            "UNIT": "other.service",
            "_COMM": "systemd",
            "MESSAGE": "Stopped other.service.",
        },
        {
            "UNIT": "nim-router.service.backup",
            "_COMM": "systemd",
            "MESSAGE": "Started nim-router.service.backup.",
        },
        {
            "_COMM": "systemd",
            "MESSAGE": "unrelated informational message",
        },
        {
            "UNIT": "nim-image-frontend.service",
            "_COMM": "systemd",
            "MESSAGE": "Started nim-image-frontend.service.",
        },
    ]
    records = isolation.journal_records(
        fake.journal_entries,
        {"nim-router.service", "nim-playground@ph01.service"},
    )
    assert len(records) == 1
    assert records[0]["units"] == ["nim-router.service"]
    report = isolation.collect_journal(
        _fixture_config(tmp_path), "2026-12-02T00:00:00Z", runner=fake
    )
    # Actual expanded production units, not another unit or a backup suffix.
    assert len(report["matching_state_or_job_records"]) == 2
    assert report["status"] == "FAIL"
    assert "not proof" in " ".join(report["limitations"])
    assert any(command[-1] == "_COMM=systemd" for command in fake.commands)


def test_journal_failure_is_inconclusive_not_empty_proof(tmp_path: Path) -> None:
    class FailedJournal(FakeSystem):
        def run(self, args: list[str], *, check: bool = False, **kwargs: object):
            if args[0] == "journalctl":
                return subprocess.CompletedProcess(args, 1, "", "no journal files")
            return super().run(args, check=check, **kwargs)

    report = isolation.collect_journal(
        _fixture_config(tmp_path), "2026-12-02", runner=FailedJournal()
    )
    assert report["status"] == "INCONCLUSIVE"
    assert report["errors"]


def test_hook_install_dry_run_install_and_refuse_overwrite(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    source = repo / "scripts" / "guardrail-hooks"
    source.mkdir(parents=True)
    (source / "pre-commit").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    installer = repo / "scripts" / "install-guardrail-hooks.sh"
    installer.write_text(INSTALL_SCRIPT.read_text(), encoding="utf-8")
    hooks = repo / ".git" / "hooks"
    target = hooks / "pre-commit"
    before = sorted(hooks.iterdir())

    dry = subprocess.run(
        ["bash", str(installer)], text=True, capture_output=True, check=False
    )
    assert dry.returncode == 0
    assert not target.exists()
    assert sorted(hooks.iterdir()) == before

    installed = subprocess.run(
        ["bash", str(installer), "--install"],
        text=True,
        capture_output=True,
        check=False,
    )
    assert installed.returncode == 0, installed.stderr
    assert target.read_text() == (source / "pre-commit").read_text()
    assert os.access(target, os.X_OK)
    original = target.read_bytes()

    refused = subprocess.run(
        ["bash", str(installer), "--install"],
        text=True,
        capture_output=True,
        check=False,
    )
    assert refused.returncode == 1
    assert "refusing to overwrite" in refused.stderr
    assert target.read_bytes() == original


def test_shell_scripts_have_valid_syntax() -> None:
    for script in (
        INSTALL_SCRIPT,
        ROOT / "scripts" / "guardrail-hooks" / "pre-commit",
    ):
        subprocess.run(["bash", "-n", str(script)], check=True)
