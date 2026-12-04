from __future__ import annotations

import importlib.util
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from nim_openai.image_models import IMAGE_MODELS
from scripts.image_systemd import prepare_chrome, require_private_file

ROOT = Path(__file__).resolve().parents[1]
MODELS = [model.public_id for model in IMAGE_MODELS if model.available]


def load_probe():
    path = ROOT / "scripts/image_probe.py"
    spec = importlib.util.spec_from_file_location("image_probe_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fake_probe_client(probe, calls, responses):
    class Response:
        def __init__(self, data):
            self.data = data

        def raise_for_status(self):
            pass

        def json(self):
            return self.data

    class Client:
        def __init__(self, **kwargs):
            assert kwargs["trust_env"] is False
            assert kwargs["headers"] == {"Authorization": "Bearer secret"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def get(self, path):
            calls.append(path)
            return Response(responses[path])

    probe.httpx.Client = Client


def passive_responses(*, active=0, resources=None, pages=None):
    if pages is None:
        pages = [
            {
                "worker": f"worker-{index // 2 + 1}",
                "model": MODELS[index % 2],
                "enabled": True,
                "frozen": True,
                "last_error": None,
            }
            for index in range(4)
        ]
    return {
        "/api/state": {
            "parallelism": 2,
            "workers": [
                {"id": "worker-1", "error": None},
                {"id": "worker-2", "error": None},
            ],
            "pages": pages,
        },
        "/metrics": {
            "active_requests": active,
            "running_requests": active,
            "waiting_requests": 0,
        },
        "/api/resources": resources or {
            "complete": True,
            "errors": {},
            "history": [],
            "workers": [{"id": "worker-1"}, {"id": "worker-2"}],
            "pss_mb": 1000,
            "uss_mb": 800,
            "rss_mb": 4000,
            "processes": 37,
        },
    }


def test_probe_reads_only_passive_endpoints_and_checks_model_assignments():
    probe = load_probe()
    calls = []
    fake_probe_client(probe, calls, passive_responses(active=1))
    result = probe.probe("http://127.0.0.1:21240", "secret")
    assert result["pages"] == 4 and result["frozen_pages"] == 4
    assert result["pss_mb"] == 1000 and result["active_requests"] == 1
    assert calls == ["/api/state", "/metrics", "/api/resources"]


def test_probe_rehearsal_accepts_idle_frozen_pages():
    probe = load_probe()
    calls = []
    fake_probe_client(probe, calls, passive_responses())
    result = probe.probe(
        "http://127.0.0.1:21240", "secret", require_idle=True, require_frozen=True
    )
    assert result["frozen_pages"] == 4 and result["active_requests"] == 0
    assert calls == ["/api/state", "/metrics", "/api/resources"]


def test_probe_requires_idle_only_for_rehearsal():
    probe = load_probe()
    fake_probe_client(probe, [], passive_responses(active=1))
    with pytest.raises(RuntimeError, match="requests are still active"):
        probe.probe("http://127.0.0.1:21240", "secret", require_idle=True)


def test_probe_rejects_duplicate_model_pages():
    probe = load_probe()
    pages = [
        {
            "worker": f"worker-{index // 2 + 1}",
            "model": MODELS[0],
            "enabled": True,
            "frozen": True,
        }
        for index in range(4)
    ]
    fake_probe_client(probe, [], passive_responses(pages=pages))
    with pytest.raises(RuntimeError, match="distinct FLUX models"):
        probe.probe("http://127.0.0.1:21240", "secret")


def test_probe_rejects_incomplete_resource_snapshot():
    probe = load_probe()
    resources = {
        "complete": False,
        "errors": {"chrome": "process_tree_missing"},
        "history": [],
        "workers": [],
    }
    fake_probe_client(probe, [], passive_responses(resources=resources))
    with pytest.raises(RuntimeError, match="resource snapshot is incomplete"):
        probe.probe("http://127.0.0.1:21240", "secret")


@pytest.fixture
def rendered_stack(tmp_path):
    unit_dir = tmp_path / "user-units"
    runtime = tmp_path / "root/runtime/images"
    config = tmp_path / "root/config"
    logs = tmp_path / "root/logs"
    release = tmp_path / "root/current/images"
    release.mkdir(parents=True)
    (release / "scripts").symlink_to(ROOT / "scripts", target_is_directory=True)
    python = release / ".venv/bin/python"
    python.parent.mkdir(parents=True)
    python.symlink_to(sys.executable)
    source = tmp_path / "subscription.yaml"
    source.write_text(
        "proxies:\n  - {name: '🇭🇰 Hong Kong丨02', server: hk.example}\n",
        encoding="utf-8",
    )
    subprocess.run(
        ["bash", "scripts/image-systemd.sh", "--render-only"],
        cwd=ROOT,
        env={
            **os.environ,
            "FREEROUTER_ROOT": str(tmp_path / "root"),
            "FREEROUTER_RELEASE": str(release),
            "FREEROUTER_COMPONENT": "images",
            "FREEROUTER_UNIT_DIR": str(unit_dir),
            "FREEROUTER_CONFIG_DIR": str(config),
            "FREEROUTER_LOGS_DIR": str(logs),
            "NIM_IMAGE_UNIT_DIR": str(tmp_path / "old-image-units"),
            "TTFT_MONITOR_UNIT_DIR": str(tmp_path / "old-monitor-units"),
            "NIM_IMAGE_RUNTIME_DIR": str(runtime),
            "NIM_IMAGE_PYTHON": str(python),
            "NIM_IMAGE_PORT_BASE": "21240",
            "NIM_IMAGE_EGRESS_SOURCE": str(source),
        },
        check=True,
        capture_output=True,
        text=True,
    )
    contents = {path.name: path.read_text() for path in unit_dir.glob("*.service")}
    return unit_dir, runtime, contents


def test_systemd_render_only_is_isolated_and_complete(rendered_stack):
    unit_dir, runtime, contents = rendered_stack
    assert set(contents) == {
        "nim-image-xvfb.service",
        "nim-image-mihomo@1.service",
        "nim-image-mihomo@2.service",
        "nim-image-chrome@1.service",
        "nim-image-chrome@2.service",
        "nim-image-worker@1.service",
        "nim-image-worker@2.service",
        "nim-image-frontend.service",
    }
    for name, content in contents.items():
        assert f"WorkingDirectory={runtime.parent.parent}/current/images" in content
        assert ".pyenv" not in content
        assert "TimeoutStopSec=30" in content
        assert "KillMode=control-group" in content
        assert "SendSIGKILL=yes" in content
        assert "NoNewPrivileges=true" in content
        assert "PrivateTmp=true" not in content
        assert "graphical-session.target" not in content
        assert "nim-router.service" not in content
        assert "8010" not in content
        assert "NIM_IMAGE_API_KEY=" not in content
        if name != "nim-image-frontend.service":
            assert "PartOf=nim-image-frontend.service" in content
        result = subprocess.run(
            ["systemd-analyze", "--user", "verify", str(unit_dir / name)],
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
    xvfb = contents["nim-image-xvfb.service"]
    assert "scripts/image-xvfb-prestart.sh" in xvfb
    assert "scripts/xvfb-prestart.sh" not in xvfb
    assert "wait-display --display :13" in xvfb
    assert (
        "start --no-block nim-image-chrome@1.service nim-image-chrome@2.service"
        in xvfb
    )
    frontend = contents["nim-image-frontend.service"]
    assert "--port 21240" in frontend
    assert "http://127.0.0.1:21244" in frontend
    assert "http://127.0.0.1:21245" in frontend
    assert "--local-api-key-file" in frontend
    assert "--state-dir" in frontend
    assert "--require-idle" not in frontend
    assert "--require-frozen" not in frontend
    assert "Upholds=" not in frontend
    assert "BindsTo=" not in frontend
    for index in (1, 2):
        chrome = contents[f"nim-image-chrome@{index}.service"]
        assert "BindsTo=nim-image-xvfb.service nim-image-mihomo" in chrome
        assert "Requires=" not in chrome
        assert "ExecStop=" not in chrome
        assert "prepare-chrome" in chrome
        assert f"start --no-block nim-image-worker@{index}.service" in chrome
        assert "--runtime-dir" in chrome
        assert "Environment=DISPLAY=:13" in chrome
        worker = contents[f"nim-image-worker@{index}.service"]
        assert f"BindsTo=nim-image-chrome@{index}.service" in worker
        assert "Requires=" not in worker
        assert f"--state-dir {runtime}/state/worker-{index}" in worker
        proxy = contents[f"nim-image-mihomo@{index}.service"]
        assert "check-private-file" in proxy
        assert f"wait-port --port {21240 + (index - 1) * 4 + 2}" in proxy
        assert "SuccessExitStatus=" not in proxy
        assert f"start --no-block nim-image-chrome@{index}.service" in proxy
    key = runtime.parent.parent / "config/image-api-key"
    assert stat.S_IMODE(key.stat().st_mode) == 0o600
    assert f"--key-file {key}" in frontend
    assert not (runtime / "image-api-key").exists()
    assert f"StandardOutput=append:{runtime.parent.parent}/logs/images.log" in frontend
    assert stat.S_IMODE(runtime.stat().st_mode) == 0o700
    for index in (1, 2):
        egress = runtime / f"egress/worker-{index}/mihomo.yaml"
        require_private_file(egress)
        assert "Hong Kong丨02" in egress.read_text()
        assert f"port: {21240 + (index - 1) * 4 + 2}" in egress.read_text()
    assert not (ROOT / ".tmp/systemd/user").exists()


def test_render_refuses_real_user_unit_directory(rendered_stack):
    _, runtime, _ = rendered_stack
    real_unit_dir = Path.home() / ".config/systemd/user/nim-image-render-test"
    result = subprocess.run(
        [
            sys.executable,
            "scripts/image_systemd.py",
            "render-only",
            "--runtime",
            str(runtime),
            "--unit-dir",
            str(real_unit_dir),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "refuses to write the real user unit directory" in result.stderr
    assert not real_unit_dir.exists()


def test_default_images_render_uses_deployment_ports_and_current_root(
    tmp_path: Path,
) -> None:
    root = tmp_path / "freerouter"
    config = root / "config"
    logs = root / "logs"
    units = root / "units/images/release-1"
    source = tmp_path / "subscription.yaml"
    source.write_text(
        "proxies:\n  - {name: '🇭🇰 Hong Kong丨02', server: hk.example}\n"
    )
    result = subprocess.run(
        ["bash", "scripts/image-systemd.sh", "--render-only"],
        cwd=ROOT,
        env={
            **os.environ,
            "FREEROUTER_ROOT": str(root),
            "FREEROUTER_RELEASE": str(ROOT),
            "FREEROUTER_COMPONENT": "images",
            "FREEROUTER_UNIT_DIR": str(units),
            "FREEROUTER_CONFIG_DIR": str(config),
            "FREEROUTER_LOGS_DIR": str(logs),
            "NIM_IMAGE_UNIT_DIR": str(tmp_path / "old-images"),
            "TTFT_MONITOR_UNIT_DIR": str(tmp_path / "old-monitor"),
            "NIM_IMAGE_EGRESS_SOURCE": str(source),
            "NIM_IMAGE_PYTHON": sys.executable,
        },
        check=True,
        capture_output=True,
        text=True,
    )
    assert "rendered" in result.stdout
    frontend = (units / "nim-image-frontend.service").read_text()
    assert "--port 8300" in frontend
    assert "8304" in frontend and "8305" in frontend
    assert "8302" in (units / "nim-image-mihomo@1.service").read_text()
    assert "8306" in (units / "nim-image-mihomo@2.service").read_text()
    assert "8329" in (units / "nim-image-chrome@1.service").read_text()
    assert "8327" in (units / "nim-image-chrome@2.service").read_text()
    assert "21240" not in frontend
    assert f"WorkingDirectory={ROOT}" in frontend


def test_bare_render_never_creates_key_in_source_checkout(tmp_path: Path) -> None:
    units = tmp_path / "units"
    runtime = tmp_path / "runtime"
    source = tmp_path / "subscription.yaml"
    source.write_text(
        "proxies:\n  - {name: '🇭🇰 Hong Kong丨02', server: hk.example}\n"
    )
    result = subprocess.run(
        [
            sys.executable,
            "scripts/image_systemd.py",
            "render-only",
            "--runtime",
            str(runtime),
            "--unit-dir",
            str(units),
            "--egress-source",
            str(source),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env={key: value for key, value in os.environ.items() if key != "FREEROUTER_ROOT"},
    )
    assert result.returncode != 0
    assert "missing private Images API key" in result.stderr
    assert not (ROOT / "config/image-api-key").exists()


def test_shared_production_xvfb_prestart_is_unchanged():
    original = subprocess.check_output(
        ["git", "show", "origin/main:scripts/xvfb-prestart.sh"], cwd=ROOT, text=True
    )
    assert (ROOT / "scripts/xvfb-prestart.sh").read_text() == original


def test_render_refuses_symlink_unit_output_and_runtime(rendered_stack, tmp_path):
    _, runtime, _ = rendered_stack
    source = tmp_path / "subscription.yaml"
    source.write_text(
        "proxies:\n  - {name: '🇭🇰 Hong Kong丨02', server: hk.example}\n"
    )
    outside = tmp_path / "outside"
    outside.mkdir()
    units = tmp_path / "unit-dir"
    units.mkdir()
    link = units / "nim-image-frontend.service"
    target = outside / "do-not-overwrite"
    target.write_text("preserve")
    link.symlink_to(target)
    result = subprocess.run(
        [
            sys.executable,
            "scripts/image_systemd.py",
            "render-only",
            "--runtime",
            str(runtime),
            "--unit-dir",
            str(units),
            "--egress-source",
            str(source),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert target.read_text() == "preserve"
    runtime_link = tmp_path / "runtime-link"
    runtime_link.symlink_to(outside, target_is_directory=True)
    result = subprocess.run(
        [
            sys.executable,
            "scripts/image_systemd.py",
            "render-only",
            "--runtime",
            str(runtime_link),
            "--unit-dir",
            str(tmp_path / "other-units"),
            "--egress-source",
            str(source),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "real directory, not a symlink" in result.stderr
    assert not (outside / "image-api-key").exists()
    private_runtime = tmp_path / "private-runtime"
    (private_runtime / "egress").mkdir(parents=True)
    (private_runtime / "egress/worker-1").symlink_to(
        outside, target_is_directory=True
    )
    result = subprocess.run(
        [
            sys.executable,
            "scripts/image_systemd.py",
            "render-only",
            "--runtime",
            str(private_runtime),
            "--unit-dir",
            str(tmp_path / "egress-units"),
            "--egress-source",
            str(source),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "real directory, not a symlink" in result.stderr
    assert not (outside / "mihomo.yaml").exists()
    config = private_runtime / "egress/worker-1"
    config.unlink()
    config.mkdir()
    target = outside / "mihomo.yaml"
    target.write_text("preserve")
    (config / "mihomo.yaml").symlink_to(target)
    result = subprocess.run(
        [
            sys.executable,
            "scripts/image_systemd.py",
            "render-only",
            "--runtime",
            str(private_runtime),
            "--unit-dir",
            str(tmp_path / "config-units"),
            "--egress-source",
            str(source),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert target.read_text() == "preserve"


def test_private_file_check_rejects_group_access_and_symlinks(tmp_path):
    path = tmp_path / "key"
    path.write_text("secret", encoding="utf-8")
    path.chmod(0o640)
    with pytest.raises(RuntimeError, match="group or others"):
        require_private_file(path)
    path.chmod(0o600)
    require_private_file(path)
    link = tmp_path / "link"
    link.symlink_to(path)
    with pytest.raises(RuntimeError, match="non-symlink"):
        require_private_file(link)


def test_prepare_chrome_passes_explicit_runtime_to_registry(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr("scripts.image_systemd.wait_port", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "scripts.image_systemd.subprocess.run",
        lambda command, **kwargs: calls.append((command, kwargs)),
    )
    runtime = tmp_path / "independent-runtime"
    prepare_chrome(
        type(
            "Args",
            (),
            {
                "cdp_port": 21269,
                "timeout": 2,
                "node_label": "Hongkong-02-worker-1",
                "runtime_dir": runtime,
                "output": runtime / "probe/pages.json",
            },
        )()
    )
    command = calls[0][0]
    assert command[command.index("--runtime-dir") + 1] == str(runtime)
    assert command[command.index("--output") + 1] == str(runtime / "probe/pages.json")


def test_systemd_install_is_explicitly_not_implemented():
    result = subprocess.run(
        ["bash", "scripts/image-systemd.sh"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1
    assert "only --render-only is supported" in result.stderr
