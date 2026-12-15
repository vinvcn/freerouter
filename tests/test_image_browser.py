from __future__ import annotations

import pytest

from nim_openai.image_api import validate_job
from nim_openai.image_browser import ImageBrowser, Page, adopt_pages
from nim_openai.image_models import IMAGE_MODELS


class FakeCDP:
    def __init__(self, response=None):
        self.calls = []
        self.response = response or {"artifacts": []}
        self.token = "fresh-captcha-token"
        self.token_calls = 0
        self.http = None

    async def evaluate(self, sid, expression, **kwargs):
        self.calls.append(("evaluate", sid, expression, kwargs))
        if "hcaptcha.execute" in expression:
            self.token_calls += 1
            return self.token
        if (
            "owner:" in expression
            or "document.documentElement.dataset.nimImageOwner || null" in expression
        ):
            return {
                "run": True,
                "hcaptcha": "object",
                "widget": True,
                "owner": '{"model":"playground-image/black-forest-labs/flux-3-image-klein","node":"Hongkong-02"}',
            }
        return {"installed": True, "paused": True}

    async def send(self, method, params=None, **kwargs):
        self.calls.append((method, params, kwargs))
        return {}

    async def close(self):
        pass


class FakeHTTP:
    def __init__(self, response):
        self.response = response
        self.calls = []

    async def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self.response

    async def aclose(self):
        pass


class FakeResponse:
    status_code = 200
    text = "{}"

    def json(self):
        return {"artifacts": [{"base64": "AA==", "finishReason": "SUCCESS"}]}


@pytest.mark.asyncio
async def test_adoption_retains_unavailable_diagnostics_and_never_uses_url_alone():
    class AdoptionCDP:
        async def send(self, method, params=None, **kwargs):
            return {
                "targetInfos": [
                    {
                        "type": "page",
                        "targetId": "diagnostic",
                        "url": IMAGE_MODELS[1].page_url,
                        "browserContextId": "qwen-context",
                    },
                    {
                        "type": "page",
                        "targetId": "unowned",
                        "url": IMAGE_MODELS[1].page_url,
                        "browserContextId": "other-context",
                    },
                ]
            }

        async def attach(self, target_id):
            return target_id

        async def evaluate(self, sid, expression, **kwargs):
            owned = sid == "diagnostic"
            return {
                "owner": '{"model":"playground-image/qwen/qwen-image","node":"Hongkong-02"}'
                if owned
                else None,
                "run": False,
                "hcaptcha": "undefined",
                "widget": False,
            }

    pages = await adopt_pages(
        AdoptionCDP(), [IMAGE_MODELS[1]], node_label="Hongkong-02"
    )
    assert list(pages) == [IMAGE_MODELS[1].public_id]
    assert pages[IMAGE_MODELS[1].public_id].enabled is False
    assert pages[IMAGE_MODELS[1].public_id].frozen is True


@pytest.mark.asyncio
async def test_available_adopted_page_starts_frozen_like_a_new_page():
    class AdoptionCDP:
        def __init__(self):
            self.calls = []

        async def send(self, method, params=None, **kwargs):
            self.calls.append((method, params, kwargs))
            if method == "Target.getTargets":
                return {"targetInfos": [{
                    "type": "page",
                    "targetId": "owned-flux",
                    "url": IMAGE_MODELS[0].page_url,
                    "browserContextId": "flux-context",
                }]}
            return {}

        async def attach(self, target_id):
            return target_id

        async def evaluate(self, sid, expression, **kwargs):
            return {
                "owner": '{"model":"playground-image/black-forest-labs/flux-3-image-klein","node":"Hongkong-02"}',
                "run": True,
                "hcaptcha": "object",
                "widget": True,
            }

    cdp = AdoptionCDP()
    pages = await adopt_pages(cdp, [IMAGE_MODELS[0]], node_label="Hongkong-02")
    assert pages[IMAGE_MODELS[0].public_id].frozen is True
    assert [
        (method, params["state"])
        for method, params, _ in cdp.calls
        if method == "Page.setWebLifecycleState"
    ] == [("Page.setWebLifecycleState", "frozen")]


@pytest.mark.asyncio
async def test_stale_page_is_rebuilt_before_minting(monkeypatch):
    browser, cdp, model = make_browser()
    stale = browser.pages[model.public_id]
    owner = '{"model":"playground-image/black-forest-labs/flux-3-image-klein","node":"Hongkong-02"}'

    async def stale_state(sid, expression, **kwargs):
        if "hcaptcha.execute" in expression:
            return "fresh-token"
        return {"run": False, "hcaptcha": "undefined", "widget": False, "owner": None}

    cdp.evaluate = stale_state
    rebuilt = Page(model, "new-target", "new-session", "new-context", frozen=True)

    async def fake_rebuild(changed_model, *, node_label):
        assert changed_model is model
        browser.pages[model.public_id] = rebuilt

    monkeypatch.setattr(browser, "_rebuild_model", fake_rebuild)

    async def ready_after_rebuild(sid, expression, **kwargs):
        if sid != "new-session":
            return await stale_state(sid, expression, **kwargs)
        if "hcaptcha.execute" in expression:
            return "fresh-token"
        if (
            "owner:" in expression
            or "document.documentElement.dataset.nimImageOwner || null" in expression
        ):
            return {"run": True, "hcaptcha": "object", "widget": True, "owner": owner}
        return {"paused": True}

    cdp.evaluate = ready_after_rebuild
    job = validate_job({"model": model.public_id, "prompt": "fox"}, editing=False)
    result = await browser.run(job, proxy=None, timeout_s=20)
    assert result["artifacts"]
    assert stale.target_id != rebuilt.target_id
    assert browser._http.calls[0][1]["headers"]["nv-captcha-token"] == "fresh-token"


@pytest.mark.asyncio
async def test_probe_never_closes_or_focuses_unowned_pages():
    from scripts.probe_image_playgrounds import inspect_one

    class ProbeCDP:
        def __init__(self):
            self.closed = []
            self.focused = []
            self.contexts = 0

        async def find_pages(self, pattern):
            return [{"targetId": "unowned-production-page"}]

        async def send(self, method, params=None, **kwargs):
            if method == "Target.closeTarget":
                self.closed.append(params["targetId"])
            if method == "Emulation.setFocusEmulationEnabled":
                self.focused.append(params)
            if method == "Target.createBrowserContext":
                self.contexts += 1
                return {"browserContextId": "probe-context"}
            if method == "Target.createTarget":
                return {"targetId": "probe-page"}
            if method == "Page.addScriptToEvaluateOnNewDocument":
                return {"identifier": "probe-script"}
            return {}

        async def attach(self, target_id):
            return target_id

    cdp = ProbeCDP()
    with pytest.raises(RuntimeError, match="unowned"):
        await inspect_one(
            cdp,
            "flux3",
            ("black-forest-labs/flux-3-image-klein", "flux-3-image-klein"),
        )
    assert cdp.closed == []
    assert cdp.focused == []
    assert cdp.contexts == 0


def test_flux_page_urls_use_canonical_playgrounds():
    for model in (IMAGE_MODELS[0], IMAGE_MODELS[3]):
        assert model.page_url == (
            f"https://build.nvidia.com/{model.route}/playground"
        )
        assert model.matches_page_url(model.page_url)
        assert not model.matches_page_url(
            f"https://build.nvidia.com/{model.route}?snippet_tab=Try"
        )


def test_qwen_route_does_not_match_its_edit_sibling():
    generation, editing = IMAGE_MODELS[1:3]
    assert generation.matches_page_url(generation.page_url)
    assert editing.matches_page_url(editing.page_url)
    assert not generation.matches_page_url(editing.page_url)
    assert not editing.matches_page_url(generation.page_url)
    assert not generation.matches_page_url(
        "https://build.nvidia.com/qwen/qwen-image-other"
    )


def make_browser():
    cdp = FakeCDP()
    browser = ImageBrowser("ws://owned")
    browser.cdp = cdp
    browser._http = FakeHTTP(FakeResponse())
    model = IMAGE_MODELS[0]
    browser.pages[model.public_id] = Page(model, "target", "session", "context")
    return browser, cdp, model


@pytest.mark.asyncio
async def test_request_wakes_mints_and_restores_nebula():
    browser, cdp, model = make_browser()
    page = browser.pages[model.public_id]
    page.frozen = True
    job = validate_job(
        {"model": model.public_id, "prompt": "fox", "reference": 0}, editing=True
    )
    result = await browser.run(job, proxy="http://127.0.0.1:21482", timeout_s=300)
    assert result["artifacts"][0]["finishReason"] == "SUCCESS"
    methods = [call[0] for call in cdp.calls]
    assert methods[0] == "Page.setWebLifecycleState"
    assert cdp.token_calls == 1
    assert not any(
        "Page.addScriptToEvaluateOnNewDocument" == method for method in methods
    )
    url, kwargs = browser._http.calls[0]
    assert url.endswith("/flux-3-image-klein")
    assert kwargs["headers"]["nv-captcha-token"] == "fresh-captcha-token"
    assert kwargs["headers"]["nv-function-id"] == model.function_id
    assert kwargs["json"]["image"] == ["data:image/png;example_id,0"]
    assert browser._http.calls[0][1]["json"]["prompt"] == "fox"


@pytest.mark.asyncio
async def test_transient_mint_navigation_revalidates_and_mints_fresh_token():
    browser, cdp, model = make_browser()
    attempts = 0
    preparations = 0
    original_prepare = browser._prepare_page

    async def transient(sid, expression, **kwargs):
        nonlocal attempts
        if "hcaptcha.execute" in expression:
            attempts += 1
            if attempts == 1:
                raise RuntimeError("-32000: Inspected target navigated or closed")
            return "fresh-after-navigation"
        return await FakeCDP.evaluate(cdp, sid, expression, **kwargs)

    async def prepare(page):
        nonlocal preparations
        preparations += 1
        return await original_prepare(page)

    cdp.evaluate = transient
    browser._prepare_page = prepare
    job = validate_job({"model": model.public_id, "prompt": "fox"}, editing=False)
    result = await browser.run(job, proxy=None, timeout_s=20)
    assert result["artifacts"]
    assert attempts == 2
    assert preparations == 2
    assert browser._http.calls[0][1]["headers"]["nv-captcha-token"] == "fresh-after-navigation"


@pytest.mark.asyncio
async def test_rejected_token_revalidates_and_retries_once_with_new_token():
    browser, cdp, model = make_browser()
    attempts = 0
    preparations = 0
    original_prepare = browser._prepare_page

    async def transient(sid, expression, **kwargs):
        nonlocal attempts
        if "hcaptcha.execute" in expression:
            attempts += 1
            return "first-token" if attempts == 1 else "fresh-after-rejection"
        return await FakeCDP.evaluate(cdp, sid, expression, **kwargs)

    async def prepare(page):
        nonlocal preparations
        preparations += 1
        return await original_prepare(page)

    class RejectedResponse:
        status_code = 403
        text = "token is invalid"

        def json(self):
            return {}

    class RejectOnceHTTP:
        def __init__(self):
            self.calls = []

        async def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            if len(self.calls) == 1:
                return RejectedResponse()
            return FakeResponse()

    cdp.evaluate = transient
    browser._prepare_page = prepare
    browser._http = RejectOnceHTTP()
    job = validate_job({"model": model.public_id, "prompt": "fox"}, editing=False)
    result = await browser.run(job, proxy=None, timeout_s=20)
    assert result["artifacts"]
    assert attempts == 2
    assert preparations == 2
    assert [call[1]["headers"]["nv-captcha-token"] for call in browser._http.calls] == [
        "first-token",
        "fresh-after-rejection",
    ]


@pytest.mark.asyncio
async def test_rejected_token_retries_at_most_once():
    browser, cdp, model = make_browser()

    class AlwaysRejected:
        status_code = 403
        text = "token is invalid"

        def json(self):
            return {}

    class RejectHTTP:
        def __init__(self):
            self.calls = []

        async def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return AlwaysRejected()

    browser._http = RejectHTTP()
    job = validate_job({"model": model.public_id, "prompt": "fox"}, editing=False)
    with pytest.raises(Exception) as caught:
        await browser.run(job, proxy=None, timeout_s=20)
    assert caught.value.code == "captcha_unavailable"
    assert len(browser._http.calls) == 2
    assert cdp.token_calls == 2


@pytest.mark.asyncio
async def test_disabled_page_does_not_mint_or_send():
    browser, cdp, model = make_browser()
    browser.set_enabled(model.public_id, False)
    job = validate_job({"model": model.public_id, "prompt": "fox"}, editing=False)
    with pytest.raises(Exception, match="disabled"):
        await browser.run(job, proxy=None, timeout_s=1)
    assert cdp.calls == []
    assert browser._http.calls == []
