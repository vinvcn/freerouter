from __future__ import annotations

import asyncio
import base64
import gc
import json
import struct
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest

from starlette.testclient import TestClient

from nim_openai.image_api import validate_job
from nim_openai.image_browser import Page
from nim_openai.image_provider import ImageConfig, ImageProvider
from nim_openai.image_server import create_image_app
from nim_openai.image_models import IMAGE_MODELS


def jpeg():
    return (
        b"\xff\xd8\xff\xc0"
        + struct.pack(">HBHHBB", 17, 8, 3, 2, 3, 0)
        + b"\x00" * 9
        + b"\xff\xd9"
    )


class FakeBrowser:
    def __init__(self):
        self.calls = []
        self.enabled = {}
        self.frozen = False
        self.cdp = None
        self.pages = {
            model.public_id: Page(model, "target", "session", "context")
            for model in IMAGE_MODELS if model.available
        }

    async def run(self, job, **kwargs):
        if not self.enabled.get(job.model.public_id, False):
            from nim_openai.errors import OpenAIError

            raise OpenAIError(
                "model is disabled", status_code=503, code="model_disabled"
            )
        self.calls.append((job, kwargs))
        return {
            "artifacts": [
                {"base64": base64.b64encode(jpeg()).decode(), "finishReason": "SUCCESS"}
            ]
        }

    async def close(self):
        pass

    async def freeze_idle(self):
        self.frozen = True

    async def snapshot(self, inspect=False):
        return [
            {
                "model": model.public_id,
                "enabled": self.enabled[model.public_id],
                "ready": True,
            }
            for model in IMAGE_MODELS
            if model.available and model.public_id in self.pages
        ]

    async def recover_stale_pages(self):
        pass

    def set_enabled(self, model, enabled):
        self.enabled[model] = enabled

    async def ensure_pages(self):
        pass

    async def set_model_state(self, model, enabled):
        self.enabled[model.public_id] = enabled

    async def retry_model(self, model, *, node_label):
        self.enabled[model.public_id] = True
        self.retried = model.public_id


def provider(tmp_path):
    fake = FakeBrowser()
    fake.enabled = {model.public_id: model.available for model in IMAGE_MODELS}
    service = ImageProvider(
        ImageConfig(
            cdp_ws="ws://owned", output_dir=tmp_path / "output", local_api_key="secret"
        ),
        browser=fake,
    )

    async def no_adopt():
        pass

    service.adopt = no_adopt
    return service


def start_asgi_request(app, payload: bytes, disconnect: asyncio.Event):
    body_sent = False
    messages = []

    async def receive():
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": payload, "more_body": False}
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/v1/images/generations",
        "raw_path": b"/v1/images/generations",
        "query_string": b"",
        "root_path": "",
        "headers": [
            (b"content-type", b"application/json"),
            (b"authorization", b"Bearer secret"),
            (b"host", b"test"),
        ],
        "client": ("test", 123),
        "server": ("test", 80),
    }
    return asyncio.create_task(app(scope, receive, send)), messages


def test_restart_restores_metrics_without_state_file(tmp_path):
    service = provider(tmp_path)
    service.metrics.total = 7
    service.metrics.succeeded = 6
    service.metrics.failed = 1
    service.metrics.images = 6
    service.metrics.latencies.extend([2.5, 4.5])
    service.metrics.models[IMAGE_MODELS[0].public_id] = {
        "requests": 7,
        "successes": 6,
        "errors": 1,
        "images": 6,
        "latencies": [2.5, 4.5],
    }
    service._save_metrics()
    assert not service._state_path.exists()
    restored = provider(tmp_path)
    assert restored.metrics.total == 7
    assert restored.metrics.succeeded == 6
    assert restored.metrics.failed == 1
    assert list(restored.metrics.latencies) == [2.5, 4.5]
    assert restored.metrics.models[IMAGE_MODELS[0].public_id]["requests"] == 7


@pytest.mark.parametrize(
    "contents", ["[]", "null", '{"models": []}', '{"history": [null]}']
)
def test_malformed_metrics_shape_falls_back_to_empty(tmp_path, contents):
    (tmp_path / "provider-metrics.json").write_text(contents)
    service = provider(tmp_path)
    assert service.metrics.total == 0
    assert service.metrics.succeeded == 0
    assert service.metrics.images == 0
    assert service.metrics.snapshot()["running_requests"] == 0


def test_disabled_state_survives_restart_and_unavailable_cannot_be_enabled(tmp_path):
    service = provider(tmp_path)
    service._desired[IMAGE_MODELS[0].public_id] = False
    service._desired[IMAGE_MODELS[1].public_id] = True
    service._save_state()
    restored = provider(tmp_path)
    assert restored._desired[IMAGE_MODELS[0].public_id] is False
    assert restored._desired[IMAGE_MODELS[1].public_id] is False


def test_passive_state_does_not_inspect_or_wake_browser(tmp_path):
    service = provider(tmp_path)

    async def forbidden(*args, **kwargs):
        raise AssertionError("passive state must not call the browser")

    service.browser.snapshot = forbidden
    state = service.state()
    assert state["parallelism"] == 1
    assert state["running_requests"] == 0
    assert state["waiting_requests"] == 0
    assert state["workers"] == [{"id": "worker-1", "busy": False, "error": None}]


def test_frontend_inherits_legacy_metrics_before_first_write(tmp_path):
    legacy = ImageProvider(
        ImageConfig(cdp_ws="ws://owned", output_dir=tmp_path / "output"),
        browser=FakeBrowser(),
    )
    legacy.metrics.total = 8
    legacy.metrics.succeeded = 6
    legacy.metrics.images = 6
    legacy._save_metrics()

    frontend = ImageProvider(
        ImageConfig(
            cdp_ws="ws://unused",
            output_dir=tmp_path / "output",
            worker_urls=("http://worker-1", "http://worker-2"),
            inherit_legacy_metrics=True,
        )
    )
    assert frontend.browser is None
    assert frontend.metrics.total == 8
    assert frontend.metrics.succeeded == 6
    assert frontend.metrics.images == 6
    assert frontend.metrics.snapshot()["running_requests"] == 0
    assert frontend._metrics_path.name == "frontend-provider-metrics.json"
    frontend.metrics.total += 1
    frontend._save_metrics()
    assert json.loads((tmp_path / "provider-metrics.json").read_text())["total"] == 8
    assert json.loads(frontend._metrics_path.read_text())["total"] == 9
    asyncio.run(frontend.close())


def test_dashboard_session_expires_on_server(monkeypatch, tmp_path):
    import nim_openai.image_provider as provider_module

    service = provider(tmp_path)
    now = time.time()
    token = service.login("secret")
    service.dashboard_auth(None, token)
    monkeypatch.setattr(provider_module.time, "time", lambda: now + 86401)
    with pytest.raises(Exception) as caught:
        service.dashboard_auth(None, token)
    assert caught.value.status_code == 401


def test_worker_does_not_inherit_frontend_metrics_and_restores_its_own(tmp_path):
    legacy = ImageProvider(
        ImageConfig(cdp_ws="ws://owned", output_dir=tmp_path / "output"),
        browser=FakeBrowser(),
    )
    legacy.metrics.total = 8
    legacy.metrics.succeeded = 6
    legacy.metrics.images = 6
    legacy._save_metrics()

    default_label_worker = ImageProvider(
        ImageConfig(
            cdp_ws="ws://owned",
            output_dir=tmp_path / "output",
            node_label="Hongkong-02-worker-2",
        ),
        browser=FakeBrowser(),
    )
    assert default_label_worker.metrics.total == 0
    assert default_label_worker.metrics.succeeded == 0
    worker = ImageProvider(
        ImageConfig(
            cdp_ws="ws://owned",
            output_dir=tmp_path / "output",
            node_label="Hongkong-02-worker-1",
        ),
        browser=FakeBrowser(),
    )
    assert worker.metrics.total == 0
    assert worker.metrics.succeeded == 0
    assert worker.metrics.images == 0
    worker.metrics.total = 5
    worker.metrics.succeeded = 4
    worker.metrics.images = 4
    worker._save_metrics()

    restored = ImageProvider(
        ImageConfig(
            cdp_ws="ws://owned",
            output_dir=tmp_path / "output",
            node_label="Hongkong-02-worker-1",
        ),
        browser=FakeBrowser(),
    )
    assert restored.metrics.total == 5
    assert restored.metrics.succeeded == 4
    assert restored.metrics.images == 4
    frontend = json.loads((tmp_path / "provider-metrics.json").read_text())
    assert frontend["total"] == 8
    assert frontend["succeeded"] == 6


def test_model_latency_history_is_bounded(tmp_path):
    service = provider(tmp_path)
    model = IMAGE_MODELS[0].public_id
    for index in range(250):
        service.metrics.start(False)
        service.metrics.start_running()
        service.metrics.finish(model, float(index), None)
    assert len(service.metrics.models[model]["latencies"]) == 200
    assert service.metrics.models[model]["latencies"][0] == 50.0
    assert service.metrics.snapshot()["models"][model]["samples"] == 200
    assert len(service.metrics.latencies) == 200


def test_malformed_worker_json_is_an_error_not_a_success(tmp_path):
    service = provider(tmp_path)

    class Client:
        async def post(self, url, **kwargs):
            return httpx.Response(200, json=[])

    service.configure_workers([("http://worker-1", Client())])

    async def scenario():
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
                editing=False,
            )
        assert caught.value.code == "upstream_protocol_error"
        metrics = service.metrics.snapshot()
        assert metrics["requests_total"] == 1
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 1
        assert metrics["images_total"] == 0
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0

    asyncio.run(scenario())


def test_unexpected_worker_error_is_an_error_not_a_success(tmp_path):
    service = provider(tmp_path)

    class Client:
        async def post(self, url, **kwargs):
            return httpx.Response(503, json={"error": "malformed"})

    service.configure_workers([("http://worker-1", Client())])

    async def scenario():
        with pytest.raises(Exception):
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
                editing=False,
            )
        metrics = service.metrics.snapshot()
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 1
        assert metrics["images_total"] == 0

    asyncio.run(scenario())


def test_local_immediate_timeout_records_failed_request(tmp_path):
    service = provider(tmp_path)
    service.cfg = ImageConfig(
        cdp_ws="ws://owned",
        output_dir=tmp_path / "output",
        local_api_key="secret",
        request_timeout_s=0.05,
    )

    async def scenario():
        await service._queue.acquire()

        async def block(job, **kwargs):
            await asyncio.sleep(1)

        service.browser.run = block
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
                editing=False,
            )
        assert caught.value.code == "upstream_timeout"
        metrics = service.metrics.snapshot()
        assert metrics["requests_total"] == 1
        assert metrics["errors_total"] == 1
        assert metrics["successes_total"] == 0
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0

    asyncio.run(scenario())


def test_dashboard_auth_fails_closed_without_a_key(tmp_path):
    service = ImageProvider(ImageConfig(
        cdp_ws="ws://unused", output_dir=tmp_path / "output", local_api_key="",
    ))
    with pytest.raises(Exception) as caught:
        service.dashboard_auth(None, None)
    assert caught.value.status_code == 401


def test_health_fails_when_required_flux_context_is_missing(tmp_path):
    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    with TestClient(app) as client:
        service.browser.pages = {}
        response = client.get("/health", headers={"Authorization": "Bearer secret"})
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "page_not_ready"


def test_dashboard_session_and_cross_site_form_protection(tmp_path):
    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    with TestClient(app) as client:
        login_page = client.get("/")
        assert login_page.status_code == 200
        assert 'id="login"' in login_page.text
        assert 'const API_PREFIX="";const EMBEDDED=false;' in login_page.text
        assert "__IMAGE_API_PREFIX__" not in login_page.text
        assert "__IMAGE_EMBEDDED__" not in login_page.text
        response = client.post("/api/session", json={"key": "secret"})
        assert response.status_code == 200
        assert "HttpOnly" in response.headers["set-cookie"]
        assert "SameSite=strict" in response.headers["set-cookie"]
        assert client.get("/v1/models").status_code == 200
        response = client.post(
            "/v1/images/generations",
            headers={
                "Origin": "https://attacker.invalid",
                "Sec-Fetch-Site": "cross-site",
            },
            json={"model": IMAGE_MODELS[0].public_id, "prompt": "must not run"},
        )
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "cross_site_forbidden"
        assert service.browser.calls == []


def test_dashboard_session_authorizes_generation_and_image_download(tmp_path):
    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    with TestClient(app) as client:
        assert client.post("/api/session", json={"key": "secret"}).status_code == 200
        response = client.post(
            "/v1/images/generations",
            json={"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
        )
        assert response.status_code == 200, response.text
        url = response.json()["images"][0]["url"]
        assert client.get(url).content == jpeg()
        client.cookies.clear()
        assert client.get(url).status_code == 401
        assert client.post(
            "/v1/images/generations",
            json={"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
        ).status_code == 401
        assert client.get(
            url, headers={"Authorization": "Bearer secret"}
        ).content == jpeg()


def test_generate_b64_url_and_serial_metrics(tmp_path):
    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    with TestClient(app) as client:
        assert client.get("/v1/models").status_code == 401
        headers = {"Authorization": "Bearer secret"}
        listed = client.get("/v1/models", headers=headers).json()["data"]
        assert len(listed) == 4
        assert not listed[0]["capabilities"]["edit_upload"]
        response = client.post(
            "/v1/images/generations",
            headers=headers,
            json={
                "model": IMAGE_MODELS[0].public_id,
                "prompt": "fox",
                "size": "1024x1024",
            },
        )
        assert response.status_code == 200, response.text
        result = response.json()
        assert base64.b64decode(result["data"][0]["b64_json"]) == jpeg()
        assert result["images"][0]["width"] == 2
        file = client.get(result["images"][0]["url"], headers=headers)
        assert file.status_code == 200 and file.content == jpeg()
        url_result = client.post(
            "/v1/images/generations",
            headers=headers,
            json={
                "model": IMAGE_MODELS[0].public_id,
                "prompt": "fox",
                "size": "1024x1024",
                "response_format": "url",
            },
        ).json()
        assert url_result["data"] == [{"url": url_result["images"][0]["url"]}]
        metrics = client.get("/metrics", headers=headers).json()
        assert metrics["requests_total"] == 2
        assert metrics["successes_total"] == 2
        assert metrics["active_requests"] == 0
        assert metrics["models"][IMAGE_MODELS[0].public_id]["samples"] == 2
        # Repeated snapshots must not discard latency history.
        assert (
            client.get("/metrics", headers=headers).json()["models"][
                IMAGE_MODELS[0].public_id
            ]["samples"]
            == 2
        )
        assert (
            client.get("/metrics", headers=headers).json()["models"][
                IMAGE_MODELS[0].public_id
            ]["samples"]
            == 2
        )


def test_parallel_requests_use_independent_workers(tmp_path):
    service = provider(tmp_path)
    both_running = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    running = 0
    peak = 0

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            nonlocal running, peak
            assert self.headers["Authorization"] == "Bearer secret"
            self.rfile.read(int(self.headers["content-length"]))
            with lock:
                running += 1
                peak = max(peak, running)
                if running == 2:
                    both_running.set()
            release.wait(5)
            with lock:
                running -= 1
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"images":[{"id":"test-image"}]}')

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}"
    try:
        async def scenario():
            service.configure_workers([
                (url, httpx.AsyncClient(transport=httpx.AsyncHTTPTransport())),
                (url, httpx.AsyncClient(transport=httpx.AsyncHTTPTransport())),
            ])
            tasks = [
                asyncio.create_task(service.generate(
                    {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
                    editing=False,
                ))
                for _ in range(2)
            ]
            assert await asyncio.to_thread(both_running.wait, 3)
            metrics = service.metrics.snapshot()
            assert metrics["running_requests"] == 2
            assert metrics["waiting_requests"] == 0
            tasks.append(asyncio.create_task(service.generate(
                {"model": IMAGE_MODELS[3].public_id, "prompt": "rabbit"},
                editing=False,
            )))
            for _ in range(100):
                if service.metrics.waiting:
                    break
                await asyncio.sleep(0.01)
            metrics = service.metrics.snapshot()
            assert metrics["running_requests"] == 2
            assert metrics["waiting_requests"] == 1
            assert metrics["queued_total"] == 1
            release.set()
            results = [await task for task in tasks]
            assert all(result["images"] for result in results)
            assert service.metrics.snapshot()["running_requests"] == 0
            assert service.metrics.snapshot()["waiting_requests"] == 0

        asyncio.run(scenario())
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()
    assert peak == 2


def test_cancelling_local_waiter_restores_queue_metrics(tmp_path):
    service = provider(tmp_path)

    async def scenario():
        started = asyncio.Event()
        release = asyncio.Event()

        async def block(job, **kwargs):
            started.set()
            await release.wait()
            return await FakeBrowser.run(service.browser, job, **kwargs)

        service.browser.run = block
        active = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        await asyncio.wait_for(started.wait(), timeout=1)
        waiter = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "rabbit"},
            editing=False,
        ))
        for _ in range(100):
            if service.metrics.snapshot()["waiting_requests"] == 1:
                break
            await asyncio.sleep(0.01)
        assert service.metrics.snapshot()["active_requests"] == 2
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 1
        assert metrics["running_requests"] == 1
        assert metrics["waiting_requests"] == 0
        assert metrics["requests_total"] == 2
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 0
        release.set()
        await active
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 1
        assert metrics["errors_total"] == 0

    asyncio.run(scenario())


def test_cancelling_admitted_local_before_operation_runs_is_neutral(
    tmp_path, monkeypatch
):
    service = provider(tmp_path)

    async def scenario():
        async def cancel_at_scheduling_boundary(*args, **kwargs):
            raise asyncio.CancelledError

        monkeypatch.setattr(asyncio, "wait", cancel_at_scheduling_boundary)
        with pytest.raises(asyncio.CancelledError):
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
                editing=False,
            )
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 0

    asyncio.run(scenario())


@pytest.mark.asyncio
async def test_http_disconnect_cancels_running_local_request(tmp_path):
    service = provider(tmp_path)
    started = asyncio.Event()
    cancelled = asyncio.Event()
    disconnect = asyncio.Event()
    body_sent = False

    async def block(job, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    service.browser.run = block
    app = create_image_app(service, chrome_profile="owned-chrome")
    payload = json.dumps({
        "model": IMAGE_MODELS[0].public_id,
        "prompt": "disconnect acceptance",
    }).encode()
    messages = []

    async def receive():
        nonlocal body_sent
        if not body_sent:
            body_sent = True
            return {"type": "http.request", "body": payload, "more_body": False}
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/v1/images/generations",
        "raw_path": b"/v1/images/generations",
        "query_string": b"",
        "root_path": "",
        "headers": [
            (b"content-type", b"application/json"),
            (b"authorization", b"Bearer secret"),
            (b"host", b"test"),
        ],
        "client": ("test", 123),
        "server": ("test", 80),
    }
    task = asyncio.create_task(app(scope, receive, send))
    await asyncio.wait_for(started.wait(), timeout=1)
    disconnect.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1)
    assert cancelled.is_set()
    metrics = service.metrics.snapshot()
    assert metrics["active_requests"] == 0
    assert metrics["running_requests"] == 0
    assert metrics["errors_total"] == 0
    assert not any(
        message["type"] == "http.response.start" for message in messages
    )


def test_http_disconnect_releases_queued_distributed_slot(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.calls = 0

        async def post(self, url, **kwargs):
            self.calls += 1
            self.started.set()
            await self.release.wait()
            return httpx.Response(200, json={"images": [{"id": "test-image"}]})

    async def scenario():
        client = Client()
        service.configure_workers([("http://worker-1", client)])
        active = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "active"},
            editing=False,
        ))
        await asyncio.wait_for(client.started.wait(), timeout=1)
        app = create_image_app(service, chrome_profile="owned-chrome")
        disconnect = asyncio.Event()
        payload = json.dumps({
            "model": IMAGE_MODELS[0].public_id,
            "prompt": "queued disconnect",
        }).encode()
        request, messages = start_asgi_request(app, payload, disconnect)
        for _ in range(100):
            if service.metrics.waiting:
                break
            await asyncio.sleep(0.01)
        assert service.metrics.waiting == 1
        disconnect.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(request, timeout=1)
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 1
        assert metrics["running_requests"] == 1
        assert metrics["waiting_requests"] == 0
        assert metrics["errors_total"] == 0
        assert client.calls == 1
        assert not any(
            message["type"] == "http.response.start" for message in messages
        )
        client.release.set()
        await asyncio.wait_for(active, timeout=1)
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["successes_total"] == 1
        assert metrics["errors_total"] == 0

    asyncio.run(scenario())


def test_http_disconnect_keeps_forwarded_worker_settling(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.calls = 0

        async def post(self, url, **kwargs):
            self.calls += 1
            self.started.set()
            await self.release.wait()
            return httpx.Response(200, json={"images": [{"id": "test-image"}]})

    async def scenario():
        client = Client()
        service.configure_workers([("http://worker-1", client)])
        app = create_image_app(service, chrome_profile="owned-chrome")
        disconnect = asyncio.Event()
        payload = json.dumps({
            "model": IMAGE_MODELS[0].public_id,
            "prompt": "forwarded disconnect",
        }).encode()
        request, messages = start_asgi_request(app, payload, disconnect)
        await asyncio.wait_for(client.started.wait(), timeout=1)
        disconnect.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(request, timeout=1)
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 1
        assert metrics["running_requests"] == 1
        assert metrics["errors_total"] == 0
        assert client.calls == 1
        assert not any(
            message["type"] == "http.response.start" for message in messages
        )
        client.release.set()
        for _ in range(100):
            metrics = service.metrics.snapshot()
            if metrics["active_requests"] == 0:
                break
            await asyncio.sleep(0.01)
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["successes_total"] == 1
        assert metrics["errors_total"] == 0

    asyncio.run(scenario())


def test_http_disconnect_observes_late_worker_failure(tmp_path, caplog):
    service = provider(tmp_path)

    class Client:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def post(self, url, **kwargs):
            self.started.set()
            await self.release.wait()
            raise httpx.ReadError("response interrupted")

    async def scenario():
        client = Client()
        service.configure_workers([("http://worker-1", client)])
        app = create_image_app(service, chrome_profile="owned-chrome")
        disconnect = asyncio.Event()
        payload = json.dumps({
            "model": IMAGE_MODELS[0].public_id,
            "prompt": "late worker failure",
        }).encode()
        request, _ = start_asgi_request(app, payload, disconnect)
        await asyncio.wait_for(client.started.wait(), timeout=1)
        disconnect.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(request, timeout=1)
        client.release.set()
        for _ in range(100):
            metrics = service.metrics.snapshot()
            if metrics["active_requests"] == 0:
                break
            await asyncio.sleep(0.01)
        assert metrics["active_requests"] == 0
        assert metrics["errors_total"] == 1
        assert metrics["successes_total"] == 0
        await asyncio.sleep(0)
        gc.collect()
        await asyncio.sleep(0)

    asyncio.run(scenario())
    assert "Task exception was never retrieved" not in caplog.text


def test_cancellation_observes_wrapper_task_failure(tmp_path, monkeypatch, caplog):
    from nim_openai.errors import OpenAIError

    service = provider(tmp_path)
    failed = asyncio.Event()

    async def fail(job, **kwargs):
        failed.set()
        raise OpenAIError("operation failed", status_code=503, code="worker_error")

    service.browser.run = fail

    async def scenario():
        async def cancel_after_operation_finishes(fs, **kwargs):
            await failed.wait()
            asyncio.current_task().cancel()
            await asyncio.sleep(0)

        monkeypatch.setattr(asyncio, "wait", cancel_after_operation_finishes)
        with pytest.raises(asyncio.CancelledError):
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "cancel race"},
                editing=False,
            )
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["errors_total"] == 0
        await asyncio.sleep(0)
        gc.collect()
        await asyncio.sleep(0)

    asyncio.run(scenario())
    assert "Task exception was never retrieved" not in caplog.text


def test_cancelling_running_local_request_is_neutral(tmp_path):
    service = provider(tmp_path)

    async def scenario():
        started = asyncio.Event()

        async def block(job, **kwargs):
            started.set()
            await asyncio.Event().wait()

        service.browser.run = block
        task = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        await asyncio.wait_for(started.wait(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 0

    asyncio.run(scenario())


def test_burst_admission_reserves_queue_slots_before_tasks_run(tmp_path):
    service = provider(tmp_path)
    service.cfg = ImageConfig(
        cdp_ws="ws://owned",
        output_dir=tmp_path / "output",
        local_api_key="secret",
        max_queue=1,
        request_timeout_s=5,
    )

    async def scenario():
        release = asyncio.Event()

        async def block(job, **kwargs):
            await release.wait()
            return await FakeBrowser.run(service.browser, job, **kwargs)

        service.browser.run = block
        tasks = [
            asyncio.create_task(service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": f"fox {index}"},
                editing=False,
            ))
            for index in range(20)
        ]
        try:
            await asyncio.sleep(0)
            metrics = service.metrics.snapshot()
            assert metrics["requests_total"] == 2
            assert metrics["active_requests"] == 2
            assert metrics["running_requests"] == 1
            assert metrics["waiting_requests"] == 1
        finally:
            release.set()
            results = await asyncio.gather(*tasks, return_exceptions=True)
        assert len(results) == 20
        assert sum(isinstance(result, dict) for result in results) == 2
        rejected = [result for result in results if isinstance(result, Exception)]
        assert len(rejected) == 18
        assert all(error.code == "queue_full" for error in rejected)

    asyncio.run(scenario())


def test_explicit_cancellation_before_deadline_is_not_a_timeout(tmp_path):
    service = provider(tmp_path)
    service.cfg = ImageConfig(
        cdp_ws="ws://owned",
        output_dir=tmp_path / "output",
        local_api_key="secret",
        request_timeout_s=5,
    )

    async def scenario():
        await service._queue.acquire()
        task = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        for _ in range(100):
            if service.metrics.snapshot()["waiting_requests"] == 1:
                break
            await asyncio.sleep(0.01)
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 0
        service._queue.release()

    asyncio.run(scenario())


def test_cancellation_during_timeout_cleanup_is_not_converted_to_timeout(tmp_path):
    service = provider(tmp_path)
    service.cfg = ImageConfig(
        cdp_ws="ws://owned",
        output_dir=tmp_path / "output",
        local_api_key="secret",
        request_timeout_s=0.02,
    )

    async def scenario():
        started = asyncio.Event()
        cleaning = asyncio.Event()
        release = asyncio.Event()

        async def block(job, **kwargs):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()

        service.browser.run = block
        task = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        await asyncio.wait_for(started.wait(), timeout=1)
        await asyncio.wait_for(cleaning.wait(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["errors_total"] == 1

    asyncio.run(scenario())


def test_local_queue_limit_and_timeout_cover_waiting_time(tmp_path):
    service = provider(tmp_path)
    service.cfg = ImageConfig(
        cdp_ws="ws://owned",
        output_dir=tmp_path / "output",
        local_api_key="secret",
        max_queue=1,
        request_timeout_s=0.05,
    )

    async def scenario():
        started = asyncio.Event()
        release = asyncio.Event()

        async def block(job, **kwargs):
            started.set()
            await release.wait()
            return await FakeBrowser.run(service.browser, job, **kwargs)

        service.browser.run = block
        active = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        await asyncio.wait_for(started.wait(), timeout=1)
        waiter = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "rabbit"},
            editing=False,
        ))
        for _ in range(100):
            if service.metrics.snapshot()["waiting_requests"] == 1:
                break
            await asyncio.sleep(0.01)
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "overflow"},
                editing=False,
            )
        assert caught.value.code == "queue_full"
        assert caught.value.status_code == 429
        await asyncio.sleep(0.1)
        release.set()
        with pytest.raises(Exception) as caught:
            await active
        assert caught.value.code == "upstream_timeout"
        with pytest.raises(Exception) as caught:
            await waiter
        assert caught.value.code == "upstream_timeout"
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["requests_total"] == 2
        assert metrics["errors_total"] == 2

    asyncio.run(scenario())


def test_distributed_connect_failure_fails_over_to_healthy_worker(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self, *, fail=False):
            self.fail = fail
            self.calls = 0

        async def post(self, url, **kwargs):
            self.calls += 1
            if self.fail:
                raise httpx.ConnectError("connection refused")
            return httpx.Response(200, json={"images": [{"id": "test-image"}]})

    async def scenario():
        failed = Client(fail=True)
        healthy = Client()
        service.configure_workers([
            ("http://worker-1", failed),
            ("http://worker-2", healthy),
        ])
        result = await service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "failover fox"},
            editing=False,
        )
        assert result["images"] == [{"id": "test-image"}]
        assert failed.calls == 1
        assert healthy.calls == 1
        assert all(not worker.lock.locked() for worker in service.workers)
        metrics = service.metrics.snapshot()
        assert metrics["requests_total"] == 1
        assert metrics["successes_total"] == 1
        assert metrics["errors_total"] == 0
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert service.state()["workers"][0]["error"] == "ConnectError"

        await service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "failover rabbit"},
            editing=False,
        )
        assert failed.calls == 1
        assert healthy.calls == 2
        metrics = service.metrics.snapshot()
        assert metrics["requests_total"] == 2
        assert metrics["successes_total"] == 2
        assert metrics["errors_total"] == 0
        assert metrics["active_requests"] == 0

    asyncio.run(scenario())


def test_distributed_connect_failure_exhausts_workers_once(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self):
            self.calls = 0

        async def post(self, url, **kwargs):
            self.calls += 1
            raise httpx.ConnectError("connection refused")

    async def scenario():
        clients = [Client(), Client()]
        service.configure_workers([
            ("http://worker-1", clients[0]),
            ("http://worker-2", clients[1]),
        ])
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "failover exhausted"},
                editing=False,
            )
        assert caught.value.code == "worker_unavailable"
        assert [client.calls for client in clients] == [1, 1]
        assert all(not worker.lock.locked() for worker in service.workers)
        metrics = service.metrics.snapshot()
        assert metrics["requests_total"] == 1
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 1
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0

    asyncio.run(scenario())


def test_distributed_read_failure_does_not_retry_ambiguous_request(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self, *, fail=False):
            self.fail = fail
            self.calls = 0

        async def post(self, url, **kwargs):
            self.calls += 1
            if self.fail:
                raise httpx.ReadError("response interrupted")
            return httpx.Response(200, json={"images": [{"id": "test-image"}]})

    async def scenario():
        failed = Client(fail=True)
        healthy = Client()
        service.configure_workers([
            ("http://worker-1", failed),
            ("http://worker-2", healthy),
        ])
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "ambiguous read"},
                editing=False,
            )
        assert caught.value.code == "worker_unavailable"
        assert failed.calls == 1
        assert healthy.calls == 0
        assert all(not worker.lock.locked() for worker in service.workers)
        metrics = service.metrics.snapshot()
        assert metrics["requests_total"] == 1
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 1
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0

    asyncio.run(scenario())


def test_distributed_timeout_drains_worker_before_reuse(tmp_path):
    started = threading.Event()
    release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["content-length"]))
            started.set()
            release.wait(5)
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"images":[{"id":"test-image"}]}')

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}"

    async def scenario():
        service = ImageProvider(ImageConfig(
            cdp_ws="ws://unused",
            output_dir=tmp_path / "output",
            local_api_key="secret",
            worker_urls=(url,),
            request_timeout_s=0.05,
        ))
        try:
            with pytest.raises(Exception) as caught:
                await service.generate(
                    {"model": IMAGE_MODELS[0].public_id, "prompt": "first"},
                    editing=False,
                )
            assert caught.value.code == "upstream_timeout"
            assert started.is_set()
            metrics = service.metrics.snapshot()
            assert metrics["active_requests"] == 1
            assert metrics["running_requests"] == 1
            from dataclasses import replace

            service.cfg = replace(service.cfg, request_timeout_s=1)
            waiter = asyncio.create_task(service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "second"},
                editing=False,
            ))
            await asyncio.sleep(0.02)
            metrics = service.metrics.snapshot()
            assert metrics["active_requests"] == 2
            assert metrics["running_requests"] == 1
            assert metrics["waiting_requests"] == 1
            release.set()
            await asyncio.wait_for(waiter, timeout=1)
            for _ in range(100):
                if service.metrics.snapshot()["active_requests"] == 0:
                    break
                await asyncio.sleep(0.01)
            metrics = service.metrics.snapshot()
            assert metrics["active_requests"] == 0
            assert metrics["running_requests"] == 0
            assert metrics["waiting_requests"] == 0
            assert metrics["successes_total"] == 2
            assert metrics["errors_total"] == 0
            assert metrics["client_timeouts_total"] == 1
        finally:
            await service.close()

    try:
        asyncio.run(scenario())
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()


def test_cancelling_distributed_waiter_releases_reserved_slot(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def post(self, url, **kwargs):
            self.started.set()
            await self.release.wait()
            return httpx.Response(200, json={"images": [{"id": "test-image"}]})

    async def scenario():
        client = Client()
        service.configure_workers([("http://worker-1", client)])
        active = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        await asyncio.wait_for(client.started.wait(), timeout=1)
        waiter = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "rabbit"},
            editing=False,
        ))
        for _ in range(100):
            if service.metrics.snapshot()["waiting_requests"] == 1:
                break
            await asyncio.sleep(0.01)
        assert not waiter.done()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 1
        assert metrics["running_requests"] == 1
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 0
        client.release.set()
        await asyncio.wait_for(active, timeout=1)
        for _ in range(100):
            if service.metrics.snapshot()["active_requests"] == 0:
                break
            await asyncio.sleep(0.01)
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 1
        assert metrics["errors_total"] == 0

    asyncio.run(scenario())


def test_distributed_waiter_deadline_releases_reserved_slot(tmp_path):
    service = provider(tmp_path)
    service.cfg = ImageConfig(
        cdp_ws="ws://owned",
        output_dir=tmp_path / "output",
        local_api_key="secret",
        request_timeout_s=5,
    )

    class Client:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def post(self, url, **kwargs):
            self.started.set()
            await self.release.wait()
            return httpx.Response(200, json={"images": [{"id": "test-image"}]})

    async def scenario():
        client = Client()
        service.configure_workers([("http://worker-1", client)])
        active = asyncio.create_task(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        await asyncio.wait_for(client.started.wait(), timeout=1)
        from dataclasses import replace

        service.cfg = replace(service.cfg, request_timeout_s=0.05)
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "rabbit"},
                editing=False,
            )
        assert caught.value.code == "upstream_timeout"
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 1
        assert metrics["running_requests"] == 1
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 0
        assert metrics["errors_total"] == 1
        assert metrics["client_timeouts_total"] == 1
        client.release.set()
        await asyncio.wait_for(active, timeout=1)
        for _ in range(100):
            if service.metrics.snapshot()["active_requests"] == 0:
                break
            await asyncio.sleep(0.01)
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["successes_total"] == 1
        assert metrics["errors_total"] == 1
        assert metrics["client_timeouts_total"] == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("queued", [False, True])
def test_cancellation_at_worker_task_registration_releases_lock_and_metrics(
    tmp_path, monkeypatch, queued
):
    service = provider(tmp_path)

    class Client:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def post(self, url, **kwargs):
            self.started.set()
            await self.release.wait()
            return httpx.Response(200, json={"images": [{"id": "test-image"}]})

    async def scenario():
        client = Client()
        service.configure_workers([("http://worker-1", client)])
        worker = service.workers[0]
        original_generate = service._worker_generate
        original_create = asyncio.create_task
        active = None

        if queued:
            active = original_create(service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "active"},
                editing=False,
            ))
            await asyncio.wait_for(client.started.wait(), timeout=1)

        def fail_at_forward(coro, **kwargs):
            if getattr(coro, "__qualname__", "") == original_generate.__qualname__:
                coro.close()
                raise asyncio.CancelledError
            return original_create(coro, **kwargs)

        monkeypatch.setattr(asyncio, "create_task", fail_at_forward)
        task = original_create(service.generate(
            {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
            editing=False,
        ))
        if queued:
            for _ in range(100):
                if service.metrics.waiting:
                    break
                await asyncio.sleep(0.01)
            assert service.metrics.waiting == 1
            client.release.set()
            await asyncio.wait_for(active, timeout=1)
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not worker.lock.locked()
        metrics = service.metrics.snapshot()
        assert metrics["active_requests"] == 0
        assert metrics["running_requests"] == 0
        assert metrics["waiting_requests"] == 0
        assert metrics["errors_total"] == 0

    asyncio.run(scenario())


def test_multipart_edit_is_validated_before_browser(tmp_path):
    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    with TestClient(app) as client:
        response = client.post(
            "/v1/images/edits",
            headers={"Authorization": "Bearer secret"},
            data={"model": IMAGE_MODELS[0].public_id, "prompt": "make it blue"},
            files={"image": ("x.png", b"not-an-image", "image/png")},
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "invalid_image"
        response = client.post(
            "/v1/images/edits",
            headers={"Authorization": "Bearer secret"},
            data={
                "model": IMAGE_MODELS[0].public_id,
                "prompt": "make it blue",
                "reference": "0",
            },
        )
        assert response.status_code == 200
        job = service.browser.calls[0][0]
        assert job.reference == 0


def test_qwen_and_upload_have_explicit_capability_errors(tmp_path):
    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    with TestClient(app) as client:
        response = client.post(
            "/v1/images/generations",
            headers={"Authorization": "Bearer secret"},
            json={"model": IMAGE_MODELS[1].public_id, "prompt": "fox"},
        )
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "model_unavailable"
        response = client.post(
            "/v1/images/edits",
            headers={"Authorization": "Bearer secret"},
            json={
                "model": IMAGE_MODELS[0].public_id,
                "prompt": "blue",
                "image": "data:image/png;base64,AA==",
            },
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "capability_unsupported"
        assert service.browser.calls == []


def test_distributed_control_rolls_back_partial_worker_change(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self, fail=False):
            self.fail = fail
            self.actions = []

        async def get(self, url, **kwargs):
            return httpx.Response(200, json={"desired": {
                IMAGE_MODELS[0].public_id: True
            }})

        async def post(self, url, **kwargs):
            self.actions.append(kwargs["json"]["action"])
            if self.fail and len(self.actions) == 1:
                return httpx.Response(503, json={"error": {"message": "not ready"}})
            return httpx.Response(200, json={"models": []})

    first = Client()
    second = Client(fail=True)
    service.configure_workers([
        ("http://worker-1", first),
        ("http://worker-2", second),
    ])

    async def scenario():
        with pytest.raises(Exception) as caught:
            await service.control({
                "model": IMAGE_MODELS[0].public_id,
                "action": "disable",
            })
        assert caught.value.code == "worker_control_failed"
        assert first.actions == ["disable", "enable"]
        assert second.actions == ["disable", "enable"]
        assert service._desired[IMAGE_MODELS[0].public_id] is True

    asyncio.run(scenario())


def test_distributed_control_rolls_back_worker_with_ambiguous_failure(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self, fail=False):
            self.fail = fail
            self.enabled = True
            self.actions = []

        async def get(self, url, **kwargs):
            return httpx.Response(200, json={"desired": {
                IMAGE_MODELS[0].public_id: self.enabled
            }})

        async def post(self, url, **kwargs):
            action = kwargs["json"]["action"]
            self.actions.append(action)
            self.enabled = action != "disable"
            if self.fail and len(self.actions) == 1:
                raise httpx.ConnectError("connection lost after mutation")
            return httpx.Response(200, json={"models": []})

    first = Client()
    second = Client(fail=True)
    service.configure_workers([
        ("http://worker-1", first),
        ("http://worker-2", second),
    ])

    async def scenario():
        with pytest.raises(Exception):
            await service.control({
                "model": IMAGE_MODELS[0].public_id,
                "action": "disable",
            })
        assert first.actions == ["disable", "enable"]
        assert second.actions == ["disable", "enable"]
        assert first.enabled is True
        assert second.enabled is True
        assert service._desired[IMAGE_MODELS[0].public_id] is True

    asyncio.run(scenario())


def test_distributed_control_restores_previously_disabled_worker(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self, fail=False):
            self.fail = fail
            self.enabled = False
            self.actions = []

        async def get(self, url, **kwargs):
            return httpx.Response(200, json={"desired": {
                IMAGE_MODELS[0].public_id: self.enabled
            }})

        async def post(self, url, **kwargs):
            action = kwargs["json"]["action"]
            self.actions.append(action)
            if self.fail and len(self.actions) == 1:
                return httpx.Response(503, json={"error": {"message": "not ready"}})
            self.enabled = action != "disable"
            return httpx.Response(200, json={"models": []})

    first = Client()
    second = Client(fail=True)
    service._desired[IMAGE_MODELS[0].public_id] = False
    service.configure_workers([
        ("http://worker-1", first),
        ("http://worker-2", second),
    ])

    async def scenario():
        with pytest.raises(Exception) as caught:
            await service.control({
                "model": IMAGE_MODELS[0].public_id,
                "action": "enable",
            })
        assert caught.value.code == "worker_control_failed"
        assert first.actions == ["enable", "disable"]
        assert first.enabled is False
        assert service._desired[IMAGE_MODELS[0].public_id] is False

    asyncio.run(scenario())


def test_frontend_resources_aggregate_workers_without_double_counting_chrome(tmp_path):
    service = ImageProvider(ImageConfig(
        cdp_ws="ws://unused",
        output_dir=tmp_path / "output",
        local_api_key="secret",
    ))
    both_started = None
    started = 0

    class Client:
        def __init__(self, pss):
            self.pss = pss

        async def get(self, url, **kwargs):
            nonlocal both_started, started
            if url.endswith("/api/state"):
                return httpx.Response(200, json={"pages": []})
            assert url.endswith("/api/resources")
            assert kwargs["headers"]["Authorization"] == "Bearer secret"
            if both_started is None:
                both_started = asyncio.Event()
            started += 1
            if started == 2:
                both_started.set()
            await asyncio.wait_for(both_started.wait(), timeout=1)
            return httpx.Response(200, json={
                "provider": {"rss_mb": 50, "pss_mb": 50, "uss_mb": 40,
                             "cpu_percent": 1, "processes": 1,
                             "peak_rss_mb": 50, "peak_pss_mb": 50,
                             "peak_uss_mb": 40},
                "chrome": {"rss_mb": 2000, "pss_mb": self.pss, "uss_mb": 400,
                           "cpu_percent": 2, "processes": 17,
                           "peak_rss_mb": 2100 if self.pss == 600 else 2200,
                           "peak_pss_mb": self.pss + 50,
                           "peak_uss_mb": 450 if self.pss == 600 else 460},
            })

    service.configure_workers([
        ("http://worker-1", Client(600)),
        ("http://worker-2", Client(550)),
    ])
    app = create_image_app(service, chrome_profile="")
    app.state.resources.snapshot = lambda: {
        # The local whole-tree peaks include both Chrome trees. Only the
        # frontend API component may contribute to the distributed sum.
        "peak_pss_mb": 1250, "peak_uss_mb": 900, "peak_rss_mb": 4850,
        "provider": {"rss_mb": 50, "pss_mb": 50, "uss_mb": 45,
                     "cpu_percent": 1, "processes": 1,
                     "peak_pss_mb": 55, "peak_uss_mb": 50, "peak_rss_mb": 55},
        "chrome": {"rss_mb": 0, "pss_mb": 0, "uss_mb": 0,
                   "cpu_percent": 0, "processes": 0},
    }
    with TestClient(app) as client:
        response = client.get(
            "/api/resources", headers={"Authorization": "Bearer secret"}
        )
    assert response.status_code == 200
    data = response.json()
    assert data["rss_mb"] == 4150.0
    assert data["pss_mb"] == 1300.0
    assert data["uss_mb"] == 925.0
    assert data["cpu_percent"] == 7.0
    assert data["processes"] == 37
    assert data["peak_pss_mb"] == 1405.0
    assert data["peak_uss_mb"] == 1040.0
    assert data["peak_rss_mb"] == 4455.0
    assert "not necessarily simultaneous" in data["peak_scope"]
    assert data["complete"] is True
    assert data["errors"] == {}
    assert data["frontend"]["pss_mb"] == 50
    assert [worker["chrome"]["pss_mb"] for worker in data["workers"]] == [600, 550]


@pytest.mark.asyncio
async def test_resources_mark_unavailable_workers_as_incomplete(tmp_path):
    service = ImageProvider(ImageConfig(
        cdp_ws="ws://unused",
        output_dir=tmp_path / "output",
        local_api_key="secret",
    ))

    class Client:
        def __init__(self, status):
            self.status = status

        async def get(self, url, **kwargs):
            return httpx.Response(self.status, json={
                "provider": {"rss_mb": 50, "pss_mb": 50, "uss_mb": 40,
                             "cpu_percent": 1, "processes": 1,
                             "peak_rss_mb": 50, "peak_pss_mb": 50,
                             "peak_uss_mb": 40},
                "chrome": {"rss_mb": 2000, "pss_mb": 600, "uss_mb": 400,
                           "cpu_percent": 2, "processes": 17,
                           "peak_rss_mb": 2000, "peak_pss_mb": 600,
                           "peak_uss_mb": 400},
            })

    service.configure_workers([
        ("http://worker-1", Client(200)),
        ("http://worker-2", Client(503)),
    ])
    local = {"provider": {"rss_mb": 50, "pss_mb": 50, "uss_mb": 45,
                          "cpu_percent": 1, "processes": 1}}
    data = await service.resources(local)
    assert data["complete"] is False
    assert data["errors"] == {"worker-2": "RuntimeError"}
    assert data["pss_mb"] == 700.0
    assert data["peak_pss_mb"] is None
    assert data["peak_uss_mb"] is None
    assert data["peak_rss_mb"] is None
    assert len(data["workers"]) == 1


@pytest.mark.asyncio
async def test_resources_do_not_turn_pending_samples_into_zero_totals(tmp_path):
    service = ImageProvider(ImageConfig(
        cdp_ws="ws://unused",
        output_dir=tmp_path / "output",
        local_api_key="secret",
    ))

    class Client:
        async def get(self, url, **kwargs):
            return httpx.Response(503, json={})

    service.configure_workers([("http://worker-1", Client())])
    data = await service.resources({"provider": {}})
    assert data["complete"] is False
    assert data["errors"] == {
        "frontend": {"sampling": "pending"}, "worker-1": "RuntimeError",
    }
    assert data["pss_mb"] is None
    assert data["processes"] is None


def test_generation_rejected_while_control_is_waiting_for_worker(tmp_path):
    service = provider(tmp_path)

    class Client:
        def __init__(self):
            self.post_started = threading.Event()
            self.release = threading.Event()

        async def get(self, url, **kwargs):
            return httpx.Response(200, json={"desired": {
                IMAGE_MODELS[0].public_id: True
            }})

        async def post(self, url, **kwargs):
            self.post_started.set()
            await asyncio.to_thread(self.release.wait, 1)
            return httpx.Response(200, json={"models": []})

    client = Client()
    service.configure_workers([("http://worker-1", client)])

    async def scenario():
        control = asyncio.create_task(service.control({
            "model": IMAGE_MODELS[0].public_id,
            "action": "disable",
        }))
        await asyncio.to_thread(client.post_started.wait, 1)
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
                editing=False,
            )
        assert caught.value.code == "model_busy"
        assert service.metrics.snapshot()["active_requests"] == 0
        client.release.set()
        await control
        with pytest.raises(Exception) as caught:
            await service.generate(
                {"model": IMAGE_MODELS[0].public_id, "prompt": "fox"},
                editing=False,
            )
        assert caught.value.code == "model_disabled"

    asyncio.run(scenario())


@pytest.mark.asyncio
async def test_local_disabled_page_cannot_run_after_lock_wait():
    from tests.test_image_browser import make_browser

    browser, cdp, model = make_browser()
    await browser._lock.acquire()
    browser.set_enabled(model.public_id, False)
    task = asyncio.create_task(browser.run(
        validate_job({"model": model.public_id, "prompt": "fox"}, editing=False),
        proxy=None,
        timeout_s=1,
    ))
    await asyncio.sleep(0.02)
    browser._lock.release()
    with pytest.raises(Exception) as caught:
        await task
    assert caught.value.code == "model_disabled"
    assert browser._http.calls == []


def test_control_disable_does_not_run_or_wake_other_pages(tmp_path):
    service = provider(tmp_path)
    app = create_image_app(service, chrome_profile="owned-chrome")
    with TestClient(app) as client:
        response = client.post(
            "/api/models/action",
            headers={"Authorization": "Bearer secret"},
            json={"model": IMAGE_MODELS[0].public_id, "action": "disable"},
        )
        assert response.status_code == 200
        assert service.browser.enabled[IMAGE_MODELS[0].public_id] is False
        response = client.post(
            "/api/models/action",
            headers={"Authorization": "Bearer secret"},
            json={"model": IMAGE_MODELS[0].public_id, "action": "retry"},
        )
        assert response.status_code == 200
        assert service.browser.enabled[IMAGE_MODELS[0].public_id] is True


async def test_window_blocks_images_preserves_metrics_auth(tmp_path, monkeypatch):
    from nim_openai.drain import acquire

    monkeypatch.setenv("NIM_DRAIN_DIR", str(tmp_path))
    app = create_image_app(provider(tmp_path), chrome_profile="owned-chrome")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        with acquire(tmp_path, "leaf", True):
            for path in ("/v1/images/generations", "/v1/images/edits"):
                assert (await client.post(path)).status_code == 503
            assert (await client.get("/metrics")).status_code == 401
            response = await client.get("/metrics", headers={"Authorization": "Bearer secret"})
            assert response.json()["drain"]["closed"]


@pytest.mark.parametrize("stage", ["leaf", "producer"])
async def test_window_blocks_active_reads_and_waits_for_health(tmp_path, monkeypatch, stage):
    from contextlib import ExitStack
    from unittest.mock import AsyncMock
    from nim_openai.drain import acquire
    from nim_openai.image_browser import ImageBrowser

    monkeypatch.setenv("NIM_DRAIN_DIR", str(tmp_path))
    service = provider(tmp_path)
    browser = service.browser
    browser.snapshot = ImageBrowser.snapshot.__get__(browser)
    browser._set_frozen = ImageBrowser._set_frozen.__get__(browser)
    browser.cdp = AsyncMock()
    for page in browser.pages.values():
        page.enabled = page.frozen = True
    downstream = AsyncMock()
    if stage == "producer":
        service.configure_workers([("http://synthetic.invalid", downstream)])
    started, finish = asyncio.Event(), asyncio.Event()

    async def inspect(*args, **kwargs):
        started.set()
        await finish.wait()
        if stage == "producer":
            return httpx.Response(200, json={"models": []})
        return dict(run=True, hcaptcha="object", quota=None, upload=True, nebula={})

    browser.cdp.evaluate.side_effect = downstream.get.side_effect = inspect
    app = create_image_app(service, chrome_profile="fake")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
        headers={"Authorization":"Bearer secret"},
    ) as client:
        for fence in ("locks", "marker"):
            with ExitStack() as stack:
                if fence == "locks":
                    for lock in (stage, stage + ".active"):
                        stack.enter_context(acquire(tmp_path, lock, True))
                else:
                    marker = tmp_path / "recovery-required"
                    marker.touch()
                    stack.callback(marker.unlink)
                for path in ("/health", "/healthz", "/api/resources"):
                    for method in ("GET", "HEAD"):
                        assert (await client.request(method, path)).status_code == 503
                assert (await client.get("/metrics")).status_code == 200
                browser.cdp.send.assert_not_awaited()
                browser.cdp.evaluate.assert_not_awaited()
                downstream.get.assert_not_awaited()
                assert all(page.frozen for page in browser.pages.values())
        running = asyncio.create_task(client.get("/health"))
        await asyncio.wait_for(started.wait(), 2)
        with acquire(tmp_path, stage, True):
            with pytest.raises(BlockingIOError):
                acquire(tmp_path, stage + ".active", True)
            finish.set()
            assert (await running).status_code == 200
            with acquire(tmp_path, stage + ".active", True):
                pass
