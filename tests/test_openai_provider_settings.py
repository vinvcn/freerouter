from __future__ import annotations

import asyncio
import base64
import json
import time
from typing import Any

import pytest

from nim_openai.errors import OpenAIError
from nim_openai.openai_oauth import (
    OpenAIOAuthConfig,
    OpenAIOAuthManager,
    mask_account_id,
    mask_email,
)
from nim_openai.openai_provider_settings import (
    DEFAULT_LIMITS,
    OpenAIProviderSettings,
    catalog_from_entries,
    catalog_from_upstream,
    public_model,
)


def entry(model_id: str, **extra: Any) -> dict[str, Any]:
    base = {
        "id": model_id,
        "name": model_id.upper(),
        "context": 400000,
        "output": 128000,
        "capabilities": {
            "streaming": True, "multi_turn": True, "images": False,
            "tools": True, "structured_output": False, "reasoning": True,
        },
    }
    base.update(extra)
    return base


def jwt(claims: dict[str, Any]) -> str:
    def enc(value: Any) -> str:
        raw = json.dumps(value, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()
    return f"{enc({'alg': 'none'})}.{enc(claims)}.sig"


class FakeResponse:
    def __init__(self, status_code: int = 200, payload: Any = None) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakePostClient:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    async def post(
        self, url: str, *, data: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Any:
        self.calls.append({"url": url, "data": dict(data or {}), "timeout": timeout})
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def aclose(self) -> None:
        return None


def oauth_manager(
    tmp_path, monkeypatch, responses: list[Any],
) -> tuple[OpenAIOAuthManager, FakePostClient, Any]:
    settings = OpenAIProviderSettings("")
    cfg = OpenAIOAuthConfig(
        redirect_uri="https://intercept.example/oauth/openai/callback",
    )
    manager = OpenAIOAuthManager(str(tmp_path / "creds.json"), settings, cfg)
    client = FakePostClient(responses)
    monkeypatch.setattr(manager, "_get_client", lambda: client)
    return manager, client, settings


# -- settings -----------------------------------------------------------


def test_catalog_models_aliases_conflicts_and_persistence(tmp_path) -> None:
    path = tmp_path / "openai-provider-settings.json"
    settings = OpenAIProviderSettings(str(path))
    catalog = catalog_from_entries([entry("gpt-test"), entry("gpt-other")])
    assert settings.sync_catalog(catalog) == []
    assert [pid for pid, _ in settings.enabled_models()] == [
        "openai/gpt-other", "openai/gpt-test",
    ]
    settings.update({
        "action": "set_model_enabled", "model": "openai/gpt-other", "enabled": False,
    })
    assert [pid for pid, _ in settings.enabled_models()] == ["openai/gpt-test"]
    settings.update({"action": "add_alias", "alias": "fast", "target": "openai/gpt-test"})
    assert settings.enabled_models() == [
        ("openai/gpt-test", "gpt-test"), ("openai/fast", "gpt-test"),
    ]
    assert settings.resolve("openai/fast") == "gpt-test"
    assert settings.resolve("openai/gpt-test") == "gpt-test"
    with pytest.raises(OpenAIError) as exc:
        settings.update({"action": "add_alias", "alias": "gpt-other", "target": "gpt-test"})
    assert exc.value.status_code == 409 and exc.value.code == "alias_conflict"
    with pytest.raises(OpenAIError) as exc:
        settings.update({"action": "add_alias", "alias": "fast", "target": "gpt-test"})
    assert exc.value.status_code == 409 and exc.value.code == "alias_exists"
    with pytest.raises(OpenAIError) as exc:
        settings.update({"action": "add_alias", "alias": "missing", "target": "gpt-nope"})
    assert exc.value.status_code == 404 and exc.value.code == "model_not_found"
    with pytest.raises(OpenAIError) as exc:
        settings.update({"action": "update_limits", "limits": {"max_concurrency": 0}})
    assert exc.value.status_code == 400
    with pytest.raises(OpenAIError) as exc:
        settings.update({"action": "update_limits", "limits": {"bogus": 1}})
    assert exc.value.code == "invalid_settings"
    settings.update({
        "action": "update_limits",
        "limits": {"max_concurrency": 3, "rpm": 0, "queue_wait_s": 12.5},
    })
    assert settings.limits["max_concurrency"] == 3
    assert settings.limits["rpm"] == 0
    assert settings.limits["queue_wait_s"] == 12.5
    assert settings.limits["proxy_url"] == "http://127.0.0.1:7897"
    assert path.stat().st_mode & 0o777 == 0o600

    # Aliases remain visible (with an explicit unavailable marker) when their
    # target model is disabled; requests fail clearly instead of mapping elsewhere.
    settings.update({
        "action": "set_model_enabled", "model": "gpt-test", "enabled": False,
    })
    snapshot = settings.snapshot()
    alias = snapshot["aliases"][0]
    assert alias["target_available"] is False and alias["error"]
    with pytest.raises(OpenAIError) as exc:
        settings.resolve("openai/fast")
    assert exc.value.status_code == 503
    assert exc.value.code == "alias_target_unavailable"
    assert settings.enabled_models() == []
    settings.update({"action": "set_alias_enabled", "alias": "fast", "enabled": False})
    settings.update({"action": "set_model_enabled", "model": "gpt-test", "enabled": True})
    with pytest.raises(OpenAIError) as exc:
        settings.resolve("openai/fast")
    assert exc.value.status_code == 404
    for bad in ("openai/gpt-test@ph01", "openai/unknown", "gpt-test", "openai/"):
        with pytest.raises(OpenAIError) as exc:
            settings.resolve(bad)
        assert exc.value.status_code == 404
    settings.update({"action": "set_alias_enabled", "alias": "fast", "enabled": True})
    settings.update({"action": "delete_alias", "alias": "fast"})
    with pytest.raises(OpenAIError) as exc:
        settings.update({"action": "delete_alias", "alias": "fast"})
    assert exc.value.code == "alias_not_found"

    settings.update({
        "action": "set_model_capabilities",
        "model": "gpt-test", "capabilities": {"tools": False, "structured_output": True},
    })
    with pytest.raises(OpenAIError) as exc:
        settings.update({
            "action": "set_model_capabilities",
            "model": "gpt-test", "capabilities": {"bogus": True},
        })
    assert exc.value.code == "invalid_settings"
    with pytest.raises(OpenAIError) as exc:
        settings.update({
            "action": "set_model_capabilities",
            "model": "nope", "capabilities": {"tools": True},
        })
    assert exc.value.status_code == 404
    reloaded = OpenAIProviderSettings(str(path))
    assert reloaded.limits == settings.limits
    assert reloaded.catalog == settings.catalog
    assert reloaded.model_enabled == settings.model_enabled
    assert reloaded.catalog["gpt-test"]["capabilities"]["tools"] is False
    assert reloaded.catalog["gpt-test"]["capabilities"]["structured_output"] is True

    # A refreshed catalog keeps disable flags for retained models and reports
    # removed entries without touching aliases.
    settings.update({"action": "add_alias", "alias": "other", "target": "gpt-other"})
    settings.update({
        "action": "set_model_enabled", "model": "gpt-other", "enabled": False,
    })
    removed = settings.sync_catalog(catalog_from_entries([entry("gpt-other"), entry("gpt-new")]))
    assert removed == ["gpt-test"]
    assert settings.model_enabled == {"gpt-other": False, "gpt-new": True}
    snap = settings.snapshot()
    assert sorted(m["id"] for m in snap["models"]) == ["gpt-new", "gpt-other"]
    assert snap["last_sync"]["ok"] is True
    assert snap["last_sync"]["catalog_count"] == 2
    assert snap["persistent"] is True
    assert "secret" not in json.dumps(snap)


def test_settings_rollback_and_invalid_load(tmp_path) -> None:
    path = tmp_path / "settings.json"
    settings = OpenAIProviderSettings(str(path))
    settings.sync_catalog(catalog_from_entries([entry("gpt-test")]))
    before = settings.snapshot()
    with pytest.raises(OpenAIError):
        settings.update({"action": "update_limits", "limits": {"max_concurrency": 0}})
    assert settings.snapshot() == before
    empty_path = tmp_path / "empty-settings.json"
    empty = OpenAIProviderSettings(str(empty_path))
    empty.record_sync_error("catalog unavailable")
    reloaded_empty = OpenAIProviderSettings(str(empty_path))
    assert reloaded_empty.catalog == {}
    assert reloaded_empty.last_sync["ok"] is False
    path.write_text("{bad", encoding="utf-8")
    with pytest.raises(RuntimeError):
        OpenAIProviderSettings(str(path))
    with pytest.raises(OpenAIError) as exc:
        settings.sync_catalog({})
    assert exc.value.status_code == 502
    assert DEFAULT_LIMITS["proxy_url"] == "http://127.0.0.1:7897"


def test_catalog_from_upstream_parses_shapes_and_conservative_defaults() -> None:
    catalog = catalog_from_upstream({"data": [
        {
            "id": "openai/gpt-test", "name": "GPT Test", "context": 1000,
            "output": 500,
            "capabilities": {"tools": True, "images": True, "bogus": True},
        },
        {"slug": "gpt-plain"},
        {"id": "bad id"},
    ]})
    assert list(catalog) == ["gpt-test", "gpt-plain"]
    caps = catalog["gpt-test"]["capabilities"]
    assert caps == {
        "streaming": True, "multi_turn": True, "images": True,
        "tools": True, "structured_output": False, "reasoning": False,
    }
    assert catalog["gpt-plain"]["capabilities"]["tools"] is False
    assert catalog["gpt-plain"]["context"] is None
    catalog2 = catalog_from_upstream({"models": [{"id": "gpt-x", "limit": {
        "context": 10, "output": 5,
    }}]})
    assert catalog2["gpt-x"]["context"] == 10
    codex = catalog_from_upstream({"models": [{
        "slug": "gpt-6.3-astra",
        "display_name": "GPT-6.3-Astra",
        "context_window": 272000,
        "max_context_window": 872000,
        "input_modalities": ["text", "image"],
        "tool_mode": "code_mode_only",
        "supports_parallel_tool_calls": True,
        "supported_reasoning_levels": [
            {"effort": "low"}, {"effort": "high"},
        ],
        "default_reasoning_level": "medium",
    }]})
    model = codex["gpt-6.3-astra"]
    assert model["name"] == "GPT-6.3-Astra"
    assert model["context"] == 272000
    assert model["output"] is None
    assert model["capabilities"] == {
        "streaming": True, "multi_turn": True, "images": True,
        "tools": True, "structured_output": False, "reasoning": True,
    }
    for bad in ({"data": []}, {"data": "nope"}, [], {"data": [{"id": "bad id"}]}):
        with pytest.raises(OpenAIError) as exc:
            catalog_from_upstream(bad)
        assert exc.value.code == "catalog_sync_failed"
    assert public_model("gpt-x") == "openai/gpt-x"


# -- OAuth --------------------------------------------------------------


@pytest.mark.asyncio
async def test_oauth_login_exchange_persists_and_redacts(tmp_path, monkeypatch) -> None:
    id_token = jwt({
        "email": "user@example.com",
        "https://api.openai.com/auth": {
            "chatgpt_account_id": "acct-12345678",
            "chatgpt_plan_type": "plus",
        },
    })
    manager, client, _settings = oauth_manager(tmp_path, monkeypatch, [
        FakeResponse(200, {
            "access_token": "access-secret",
            "refresh_token": "refresh-secret",
            "id_token": id_token,
            "expires_in": 3600,
            "token_type": "Bearer",
            "scope": "openid profile email offline_access",
        }),
    ])
    started = manager.begin_login()
    assert started["redirect_uri"] == "https://intercept.example/oauth/openai/callback"
    assert started["authorize_url"].startswith("https://")
    assert "code_challenge_method=S256" in started["authorize_url"]
    assert "client_id=app_" in started["authorize_url"]
    state = started["state"]

    with pytest.raises(OpenAIError) as exc:
        await manager.complete_login(callback_url=(
            "http://localhost:1455/auth/callback?code=abc&state=wrong"
        ))
    assert exc.value.code == "oauth_state_invalid"
    assert client.calls == []

    snapshot = await manager.complete_login(callback_url=(
        f"http://localhost:1455/auth/callback?code=abc123&state={state}"
    ))
    assert snapshot["status"] == "ok" and snapshot["signed_in"] is True
    assert snapshot["email"] == "u***@example.com"
    assert snapshot["account_id"] == "***5678"
    assert snapshot["plan"] == "plus"
    assert "secret" not in json.dumps(snapshot)
    assert len(client.calls) == 1
    call = client.calls[0]
    assert call["data"]["grant_type"] == "authorization_code"
    assert call["data"]["code"] == "abc123"
    assert call["data"]["code_verifier"]
    assert call["timeout"] == 15.0
    path = tmp_path / "creds.json"
    assert path.stat().st_mode & 0o777 == 0o600
    saved = json.loads(path.read_text())
    assert saved["access_token"] == "access-secret"
    assert saved["account_id"] == "acct-12345678"
    assert mask_email("user@example.com") == "u***@example.com"
    assert mask_email("no-at") is None
    assert mask_account_id("ab") == "***"

    # A second exchange needs a fresh pending login (state is single-use).
    with pytest.raises(OpenAIError) as exc:
        await manager.complete_login(callback_url=(
            f"http://localhost:1455/auth/callback?code=abc&state={state}"
        ))
    assert exc.value.code == "oauth_state_invalid"

    # Reloaded manager has the same account and never exposes raw values.
    reloaded = OpenAIOAuthManager(
        str(path), OpenAIProviderSettings(""),
        OpenAIOAuthConfig(redirect_uri="https://intercept.example/cb"),
    )
    assert reloaded.signed_in is True
    assert reloaded.credentials.account_id == "acct-12345678"
    assert "secret" not in json.dumps(reloaded.account_snapshot())
    await manager.close()
    await reloaded.close()


@pytest.mark.asyncio
async def test_oauth_refresh_single_flight_rotation_and_reauth(tmp_path, monkeypatch) -> None:
    manager, client, _settings = oauth_manager(tmp_path, monkeypatch, [
        FakeResponse(200, {
            "access_token": "access-new",
            "refresh_token": "refresh-rotated",
            "expires_in": 3600,
        }),
        FakeResponse(400, {"error": "invalid_grant"}),
    ])
    manager.credentials = manager._credentials_from_token_payload({
        "access_token": "access-old",
        "refresh_token": "refresh-old",
        "expires_in": -10,
        "id_token": jwt({"email": "user@example.com"}),
    }, previous=None)
    manager._save()
    tokens = await asyncio.gather(
        manager.access_token(), manager.access_token(), manager.access_token(),
    )
    assert tokens == ["access-new", "access-new", "access-new"]
    assert len(client.calls) == 1
    assert client.calls[0]["data"]["refresh_token"] == "refresh-old"
    saved = json.loads((tmp_path / "creds.json").read_text())
    assert saved["access_token"] == "access-new"
    assert saved["refresh_token"] == "refresh-rotated"
    assert saved["email"] == "user@example.com"
    assert "access-new" not in json.dumps(manager.account_snapshot())

    # Force a refresh; upstream rejection marks the account as needing reauth
    # and subsequent requests fail fast without calling the token endpoint.
    with pytest.raises(OpenAIError) as exc:
        await manager.refresh(force=True)
    assert exc.value.status_code == 401
    assert exc.value.code == "openai_reauth_required"
    assert manager.account_snapshot()["status"] == "reauth_required"
    assert manager.signed_in is False
    with pytest.raises(OpenAIError) as exc:
        await manager.access_token()
    assert exc.value.code == "openai_reauth_required"
    assert len(client.calls) == 2
    await manager.close()


@pytest.mark.asyncio
async def test_oauth_refresh_network_error_keeps_credentials(tmp_path, monkeypatch) -> None:
    import httpx

    manager, client, _settings = oauth_manager(tmp_path, monkeypatch, [
        httpx.ConnectError("down"),
    ])
    manager.credentials = manager._credentials_from_token_payload({
        "access_token": "access-old",
        "refresh_token": "refresh-old",
        "expires_in": -10,
    }, previous=None)
    with pytest.raises(OpenAIError) as exc:
        await manager.access_token()
    assert exc.value.status_code == 502
    assert exc.value.code == "openai_token_refresh_failed"
    assert manager.credentials is not None
    assert manager.credentials.needs_reauth is False
    await manager.close()


@pytest.mark.asyncio
async def test_oauth_logout_revokes_and_deletes_even_if_revoke_fails(
    tmp_path, monkeypatch,
) -> None:
    import httpx

    for revoke_response in (FakeResponse(200, {}), httpx.ConnectError("down")):
        subdir = tmp_path / f"case-{id(revoke_response)}"
        subdir.mkdir()
        manager, client, _settings = oauth_manager(subdir, monkeypatch, [revoke_response])
        manager.credentials = manager._credentials_from_token_payload({
            "access_token": "access-secret",
            "refresh_token": "refresh-secret",
            "expires_in": 3600,
        }, previous=None)
        manager._save()
        creds_path = subdir / "creds.json"
        assert creds_path.exists()
        snapshot = await manager.logout()
        assert snapshot["status"] == "signed_out" and snapshot["signed_in"] is False
        assert not creds_path.exists()
        assert len(client.calls) == 1
        assert client.calls[0]["data"]["token"] == "refresh-secret"
        assert "refresh-secret" not in json.dumps(snapshot)
        await manager.close()


@pytest.mark.asyncio
async def test_oauth_manual_code_and_pending_expiry(tmp_path, monkeypatch) -> None:
    manager, client, _settings = oauth_manager(tmp_path, monkeypatch, [
        FakeResponse(200, {"access_token": "a", "refresh_token": "r", "expires_in": 60}),
    ])
    started = manager.begin_login()
    snapshot = await manager.complete_login(code="manual-code", state=started["state"])
    assert snapshot["signed_in"] is True
    assert client.calls[0]["data"]["code"] == "manual-code"
    # Expired pending flow is rejected.
    started = manager.begin_login()
    manager._pending["created"] = time.monotonic() - 1000
    with pytest.raises(OpenAIError) as exc:
        await manager.complete_login(code="x", state=started["state"])
    assert exc.value.code == "oauth_state_invalid"
    with pytest.raises(OpenAIError) as exc:
        await manager.complete_login(callback_url="http://localhost/cb?error=access_denied")
    assert exc.value.code == "oauth_denied"
    await manager.close()


def test_access_log_redacts_oauth_codes_and_tokens() -> None:
    import logging

    from nim_openai.openai_oauth import (
        SensitiveAccessLogFilter,
        redact_query_secrets,
    )

    raw = (
        "GET /oauth/openai/callback?code=abc123&state=state456 HTTP/1.1"
        " access_token=leak refresh_token=leak2"
    )
    redacted = redact_query_secrets(raw)
    assert "abc123" not in redacted and "state456" not in redacted
    assert "code=[REDACTED]&state=[REDACTED]" in redacted
    record = logging.LogRecord(
        "uvicorn.access", logging.INFO, __file__, 1,
        "%s - %s", ("127.0.0.1", raw), None,
    )
    assert SensitiveAccessLogFilter().filter(record) is True
    message = record.getMessage()
    assert "abc123" not in message and "leak" not in message
    assert "[REDACTED]" in message
