from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "nim-stack.sh"


@pytest.fixture
def fake_curl(tmp_path: Path) -> tuple[Path, Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "curl.jsonl"
    curl = bin_dir / "curl"
    curl.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        "with open(os.environ['CURL_LOG'], 'a') as f:\n"
        "    f.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "if os.environ.get('CURL_FAIL'):\n"
        "    print('control unavailable', file=sys.stderr)\n"
        "    raise SystemExit(22)\n"
        "print(os.environ.get('CURL_RESPONSE', ''))\n",
        encoding="utf-8",
    )
    curl.chmod(0o755)
    return bin_dir, log


def run_maintenance(
    fake_curl: tuple[Path, Path], *args: str, fail: bool = False,
    response: dict | str | None = None, router_url: str | None = None,
) -> tuple[subprocess.CompletedProcess[str], list[list[str]]]:
    bin_dir, log = fake_curl
    if response is None:
        action = args[1] if len(args) > 1 else "status"
        response = {
            "enabled": action == "on", "persistent": True, "degraded": False,
        }
    if not isinstance(response, str):
        response = json.dumps(response)
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "CURL_LOG": str(log),
        "CURL_FAIL": "1" if fail else "",
        "CURL_RESPONSE": response,
    }
    if router_url is not None:
        env["NIM_ROUTER_URL"] = router_url
    result = subprocess.run(
        ["bash", str(SCRIPT), *args], cwd=ROOT, env=env, text=True,
        capture_output=True, check=False,
    )
    calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
    return result, calls


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
@pytest.mark.parametrize(("action", "enabled"), [("on", "true"), ("off", "false")])
def test_maintenance_posts_to_unified_loopback_router(
    fake_curl, action, enabled,
):
    result, calls = run_maintenance(fake_curl, "maintenance", action)
    assert result.returncode == 0, result.stderr
    assert len(calls) == 1
    call = calls[0]
    assert call[-1] == "http://127.0.0.1:8011/control/maintenance"
    assert call[call.index("-d") + 1] == f'{{"enabled":{enabled}}}'
    assert "--noproxy" in call and "--fail-with-body" in call
    assert json.loads(result.stdout)["enabled"] is (action == "on")


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
def test_maintenance_status_does_not_write_or_depend_on_wrapper_unit(fake_curl):
    result, calls = run_maintenance(fake_curl, "maintenance", "status")
    assert result.returncode == 0, result.stderr
    assert len(calls) == 1
    assert "-d" not in calls[0]
    assert calls[0][-1] == "http://127.0.0.1:8011/control/maintenance"


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
def test_maintenance_propagates_control_failure(fake_curl):
    result, calls = run_maintenance(fake_curl, "maintenance", "on", fail=True)
    assert result.returncode == 22
    assert "control unavailable" in result.stderr
    assert len(calls) == 1


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
def test_loopback_url_trailing_slash_uses_canonical_control_path(fake_curl):
    result, calls = run_maintenance(
        fake_curl, "maintenance", "on", router_url="http://127.0.0.1:8011/",
    )
    assert result.returncode == 0, result.stderr
    assert calls[0][-1] == "http://127.0.0.1:8011/control/maintenance"


def test_maintenance_rejects_unknown_action_without_calling_router(fake_curl):
    result, calls = run_maintenance(fake_curl, "maintenance", "maybe")
    assert result.returncode == 2
    assert "usage:" in result.stderr
    assert calls == []


@pytest.mark.parametrize(
    "response",
    [
        {"enabled": False, "persistent": True, "degraded": False},
        {"enabled": True, "persistent": False, "degraded": False},
        {"enabled": True, "persistent": True, "degraded": True},
        "not-json",
        "",
    ],
)
def test_on_rejects_unconfirmed_or_unhealthy_transition(fake_curl, response):
    result, _ = run_maintenance(fake_curl, "maintenance", "on", response=response)
    assert result.returncode != 0
    assert "maintenance" in result.stderr


@pytest.mark.parametrize("response", ["", "null", "[]", "not-json", {"enabled": "yes"}])
def test_status_rejects_invalid_json_shape(fake_curl, response):
    result, _ = run_maintenance(fake_curl, "maintenance", "status", response=response)
    assert result.returncode != 0
    assert "maintenance" in result.stderr


@pytest.mark.parametrize(
    "url",
    [
        "http://192.168.1.2:8011", "https://127.0.0.1:8011",
        "http://user:pass@127.0.0.1:8011", "http://attacker.example",
    ],
)
def test_remote_or_unsafe_control_url_is_rejected_before_curl(fake_curl, url):
    result, calls = run_maintenance(fake_curl, "maintenance", "on", router_url=url)
    assert result.returncode != 0
    assert "loopback http URL" in result.stderr
    assert calls == []
