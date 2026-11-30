from __future__ import annotations

import importlib.util
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from nim_openai.image_browser import ImageBrowser, Page
from nim_openai.image_models import IMAGE_MODELS
from nim_openai.image_resources import ResourceMonitor


class FakeCDP:
    def __init__(self):
        self.calls = []

    async def send(self, method, params=None, **kwargs):
        self.calls.append((method, params, kwargs))
        return {}

    async def evaluate(self, *args, **kwargs):
        return {"run": True, "hcaptcha": "object", "widget": True}

    async def close(self):
        pass


@pytest.mark.asyncio
async def test_disable_freezes_only_target_and_enable_validates_it():
    browser = ImageBrowser("ws://owned")
    cdp = FakeCDP()
    browser.cdp = cdp
    first, second = IMAGE_MODELS[0], IMAGE_MODELS[3]
    browser.pages = {
        first.public_id: Page(first, "one", "session-one", "context-one"),
        second.public_id: Page(second, "two", "session-two", "context-two"),
    }
    await browser.set_model_state(first, False)
    assert browser.pages[first.public_id].frozen is True
    assert browser.pages[second.public_id].frozen is False
    await browser.set_model_state(first, True)
    assert browser.pages[first.public_id].frozen is False
    assert [
        call[1]["state"] for call in cdp.calls if call[0] == "Page.setWebLifecycleState"
    ] == ["frozen", "active"]
    assert all(
        call[2].get("session_id") == "session-one"
        for call in cdp.calls
        if call[0] == "Page.setWebLifecycleState"
    )


def test_resource_snapshot_reports_physical_and_private_memory(monkeypatch):
    mib = 1024 * 1024

    class Process:
        def __init__(self, pid, rss, pss, uss):
            self.pid = pid
            self._memory = SimpleNamespace(rss=rss * mib)
            self._full = SimpleNamespace(
                rss=rss * mib, pss=pss * mib, uss=uss * mib
            )

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_info(self):
            return self._memory

        def memory_full_info(self):
            return self._full

    monitor = ResourceMonitor("/owned/profile", interval_s=0.01)
    monkeypatch.setattr(monitor, "provider_pid", 10)
    monkeypatch.setattr(monitor, "_processes", lambda: [
        Process(10, rss=300, pss=100, uss=80),
        Process(11, rss=200, pss=50, uss=40),
    ])
    monitor.start()
    for _ in range(100):
        snapshot = monitor.snapshot()
        if snapshot["history"] and snapshot["peak_pss_mb"]:
            break
        threading.Event().wait(0.01)
    assert snapshot["rss_mb"] == 500.0
    assert snapshot["pss_mb"] == 150.0
    assert snapshot["uss_mb"] == 120.0
    assert snapshot["peak_pss_mb"] == 150.0
    assert snapshot["peak_uss_mb"] == 120.0
    assert snapshot["provider"]["peak_pss_mb"] == 100.0
    assert snapshot["provider"]["peak_uss_mb"] == 80.0
    assert snapshot["history"][-1]["pss_mb"] == 150.0
    assert snapshot["history"][-1]["uss_mb"] == 120.0
    assert "PSS" in snapshot["scope"]
    monitor.close()


def test_missing_owned_chrome_is_not_a_complete_zero_sample(monkeypatch):
    mib = 1024 * 1024

    class Process:
        pid = 10

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_full_info(self):
            return SimpleNamespace(rss=300*mib, pss=100*mib, uss=80*mib)

    monitor = ResourceMonitor("/owned/profile")
    monkeypatch.setattr(monitor, "provider_pid", 10)
    monkeypatch.setattr(monitor, "_processes", lambda: [Process()])
    snapshot = monitor.sample(force=True)
    assert snapshot["complete"] is False
    assert snapshot["errors"] == {"chrome": "process_tree_missing"}


def test_disappearing_owned_process_does_not_advance_history_or_peaks(monkeypatch):
    import psutil

    mib = 1024 * 1024

    class Process:
        def __init__(self, pid, *, disappear=False):
            self.pid = pid
            self.disappear = disappear

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_full_info(self):
            if self.disappear:
                raise psutil.NoSuchProcess(self.pid)
            return SimpleNamespace(rss=300*mib, pss=100*mib, uss=80*mib)

    child = Process(11)
    monitor = ResourceMonitor("/owned/profile")
    monkeypatch.setattr(monitor, "provider_pid", 10)
    monkeypatch.setattr(
        monitor, "_processes", lambda: [Process(10), child]
    )
    monitor.sample(force=True)
    established = monitor.sample(force=True)
    assert established["peak_pss_mb"] == 200.0
    assert len(established["history"]) == 1

    child.disappear = True
    snapshot = monitor.sample(force=True)
    assert snapshot["complete"] is False
    assert snapshot["errors"]["chrome"] == "process_read_failed"
    assert snapshot["pss_mb"] is None
    assert snapshot["rss_mb"] is None
    assert snapshot["uss_mb"] is None
    assert snapshot["processes"] is None
    assert snapshot["peak_pss_mb"] == 200.0
    assert snapshot["history"] == established["history"]


def test_partial_chrome_tree_enumeration_is_incomplete(monkeypatch):
    import psutil

    mib = 1024 * 1024

    class Process:
        def __init__(self, pid, args=(), *, children=(), child_error=None):
            self.pid = pid
            self.args = list(args)
            self._children = list(children)
            self.child_error = child_error

        def cmdline(self):
            return self.args

        def children(self, recursive=True):
            if self.child_error is not None:
                raise self.child_error
            return self._children

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_full_info(self):
            return SimpleNamespace(rss=100*mib, pss=50*mib, uss=40*mib)

    profiles = ["/owned/one", "/owned/two"]
    provider = Process(1)
    readable = Process(10, ["chrome", f"--user-data-dir={profiles[0]}"], children=[Process(11)])
    inaccessible = Process(
        20,
        ["chrome", f"--user-data-dir={profiles[1]}"],
        child_error=psutil.AccessDenied(20),
    )
    monitor = ResourceMonitor(profiles)
    monkeypatch.setattr(monitor, "provider_pid", 1)
    monkeypatch.setattr(
        "nim_openai.image_resources.psutil.process_iter",
        lambda attrs: [provider, readable, inaccessible],
    )
    snapshot = monitor.sample(force=True)
    assert snapshot["complete"] is False
    assert snapshot["errors"]["chrome"] == "process_tree_read_failed"
    assert snapshot["pss_mb"] is None
    assert snapshot["peak_pss_mb"] == 0.0


def test_component_peaks_are_independent_maxima(monkeypatch):
    mib = 1024 * 1024
    samples = iter(((10, 10), (10, 10), (100, 10), (100, 10),
                    (50, 60), (50, 60)))

    class Process:
        def __init__(self, pid):
            self.pid = pid

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_full_info(self):
            provider, chrome = next(samples)
            value = provider if self.pid == 10 else chrome
            return SimpleNamespace(rss=value*mib, pss=value*mib, uss=value*mib)

    monitor = ResourceMonitor("/owned/profile")
    monkeypatch.setattr(monitor, "provider_pid", 10)
    monkeypatch.setattr(monitor, "_processes", lambda: [Process(10), Process(11)])
    monitor.sample(force=True)
    monitor.sample(force=True)
    snapshot = monitor.sample(force=True)
    assert snapshot["peak_pss_mb"] == 160.0
    assert snapshot["provider"]["peak_pss_mb"] == 100.0
    assert snapshot["chrome"]["peak_pss_mb"] == 60.0


def test_stale_sampling_failure_is_not_a_complete_snapshot(monkeypatch):
    mib = 1024 * 1024

    class Process:
        pid = 10

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_full_info(self):
            return SimpleNamespace(rss=300*mib, pss=100*mib, uss=80*mib)

    monitor = ResourceMonitor([], interval_s=0.01)
    monkeypatch.setattr(monitor, "provider_pid", 10)
    monkeypatch.setattr(monitor, "_processes", lambda: [Process()])
    assert monitor.sample(force=True)["complete"] is True
    monkeypatch.setattr(monitor, "sample", lambda **kwargs: (_ for _ in ()).throw(
        OSError("proc unavailable"),
    ))
    monitor.start()
    for _ in range(100):
        if monitor._sampling_error:
            break
        threading.Event().wait(0.01)
    monkeypatch.setattr(monitor, "last_sample", time.monotonic() - 1)
    snapshot = monitor.snapshot()
    assert snapshot["complete"] is False
    assert snapshot["errors"]["sampling"] == "OSError"
    assert snapshot["pss_mb"] is None
    assert snapshot["rss_mb"] is None
    assert snapshot["uss_mb"] is None
    assert snapshot["processes"] is None
    monitor.close()


def test_first_resource_sample_establishes_baseline_without_peak(monkeypatch):
    mib = 1024 * 1024

    class Process:
        pid = 10

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_full_info(self):
            return SimpleNamespace(rss=300*mib, pss=100*mib, uss=80*mib)

    monitor = ResourceMonitor([])
    monkeypatch.setattr(monitor, "provider_pid", 10)
    monkeypatch.setattr(monitor, "_processes", lambda: [Process()])
    first = monitor.sample(force=True)
    assert first["pss_mb"] == 100.0
    assert first["peak_pss_mb"] == 0.0
    assert first["history"] == []
    second = monitor.sample(force=True)
    assert second["peak_pss_mb"] == 100.0
    assert second["history"][-1]["pss_mb"] == 100.0


def test_snapshot_reads_background_sample_without_blocking_event_loop(monkeypatch):
    started = threading.Event()
    release = threading.Event()
    mib = 1024 * 1024

    class Process:
        pid = 10

        def cpu_times(self):
            return (0.25, 0.25)

        def memory_full_info(self):
            if not started.is_set():
                started.set()
                assert release.wait(2)
            return SimpleNamespace(rss=300*mib, pss=100*mib, uss=80*mib)

    monitor = ResourceMonitor([], interval_s=0.01)
    monkeypatch.setattr(monitor, "provider_pid", 10)
    monkeypatch.setattr(monitor, "_processes", lambda: [Process()])
    monitor.start()
    try:
        assert started.wait(1)
        before = time.monotonic()
        assert monitor.snapshot()["pss_mb"] is None
        assert time.monotonic() - before < 0.1
        release.set()
        for _ in range(100):
            snapshot = monitor.snapshot()
            if snapshot["history"] and snapshot["peak_pss_mb"]:
                break
            threading.Event().wait(0.01)
        assert snapshot["pss_mb"] == 100.0
        assert snapshot["peak_pss_mb"] == 100.0
        assert snapshot["history"][-1]["pss_mb"] == 100.0
    finally:
        release.set()
        monitor.close()


def test_resource_sampling_starts_after_provider_startup(tmp_path):
    from starlette.testclient import TestClient

    from nim_openai.image_server import create_image_app
    from tests.test_image_provider import provider

    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    events = []
    startup = service.startup
    close = service.close

    async def recorded_startup():
        events.append("provider-start")
        await startup()

    async def recorded_close():
        events.append("provider-close")
        await close()

    service.startup = recorded_startup
    service.close = recorded_close
    app.state.resources.start = lambda: events.append("resource-start")
    app.state.resources.close = lambda: events.append("resource-close")
    with TestClient(app):
        assert events == ["provider-start", "resource-start"]
    assert events == [
        "provider-start", "resource-start", "resource-close", "provider-close",
    ]


def load_image_node():
    path = Path(__file__).parents[1] / "scripts/image_node.py"
    spec = importlib.util.spec_from_file_location("image_node_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_port_layout_can_shift_to_the_worktree_allocation(monkeypatch):
    module = load_image_node()
    assert module.PORTS == {
        "provider": 21480, "proxy": 21482, "proxy_control": 21483, "cdp": 21509,
    }
    assert [worker["port"] for worker in module.WORKERS] == [21484, 21485]
    assert [worker["cdp"] for worker in module.WORKERS] == [21509, 21507]

    monkeypatch.setenv("NIM_IMAGE_PORT_BASE", "21240")
    ports, workers = module.ports_from_environ()
    assert ports == {
        "provider": 21240, "proxy": 21242, "proxy_control": 21243, "cdp": 21269,
    }
    assert [worker["port"] for worker in workers] == [21244, 21245]
    assert [worker["proxy"] for worker in workers] == [21242, 21246]
    assert [worker["proxy_control"] for worker in workers] == [21243, 21247]
    assert [worker["cdp"] for worker in workers] == [21269, 21267]


def test_invalid_port_base_fails_before_starting_processes(monkeypatch):
    module = load_image_node()
    monkeypatch.setenv("NIM_IMAGE_PORT_BASE", "65507")
    with pytest.raises(RuntimeError, match="between 1 and 65506"):
        module.start()
    monkeypatch.setenv("NIM_IMAGE_PORT_BASE", "not-a-port")
    with pytest.raises(RuntimeError, match="must be an integer"):
        module.start()


def test_port_preflight_covers_both_workers(monkeypatch):
    module = load_image_node()
    monkeypatch.setenv("NIM_IMAGE_PORT_BASE", "21240")
    module.PORTS, module.WORKERS = module.ports_from_environ()
    checked = []

    class Socket:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    def check(address, timeout):
        checked.append(address[1])
        raise OSError("closed")

    monkeypatch.setattr(
        module, "socket", SimpleNamespace(create_connection=check)
    )
    module.preflight_ports(module.PORTS, module.WORKERS)
    assert checked == [
        21240, 21242, 21243, 21269,
        21244, 21242, 21243, 21269,
        21245, 21246, 21247, 21267,
    ]


def test_duplicate_start_never_rolls_back_running_stack(monkeypatch):
    module = load_image_node()
    monkeypatch.setattr(module, "read_state", lambda: {
        "processes": {"provider": {"pid": 123}}
    })
    monkeypatch.setattr(module, "matches", lambda *args: True)
    calls = []
    monkeypatch.setattr(
        module, "preflight_ports", lambda *args: calls.append("preflight")
    )
    monkeypatch.setattr(module, "stop", lambda: calls.append("stop"))
    with pytest.raises(RuntimeError, match="already running"):
        module.start_with_rollback()
    assert calls == []


def test_monitor_matches_exact_chrome_root_argument(monkeypatch):
    profile = "/owned/profile"
    monitor = ResourceMonitor(profile)

    class Process:
        def __init__(self, pid, args, children=()):
            self.pid = pid
            self.args = args
            self._children = list(children)

        def cmdline(self):
            return self.args

        def children(self, recursive=True):
            return self._children

    main = Process(10, ["chrome", f"--user-data-dir={profile}"])
    renderer = Process(11, ["chrome", "--type=renderer"])
    similar = Process(20, ["chrome", f"--user-data-dir={profile}-other"])
    monkeypatch.setattr(monitor, "provider_pid", 999)
    monkeypatch.setattr(
        "nim_openai.image_resources.psutil.process_iter",
        lambda attrs: [main, renderer, similar],
    )
    monkeypatch.setattr(main, "children", lambda recursive=True: [renderer])
    assert [proc.pid for proc in monitor._processes()] == [10, 11]
