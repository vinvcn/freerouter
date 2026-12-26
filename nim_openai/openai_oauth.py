"""Single-account ChatGPT OAuth (PKCE) credential management.

Tokens are persisted with mode 0600, refreshed single-flight, and never
returned in snapshots or logs. The browser callback can either be handled by
a temporary loopback listener or by pasting the callback URL / code after
login, so the provider also works when the callback runs through the
intercept application port.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import html
import json
import logging
import re
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx

from .errors import OpenAIError
from .openai_provider_settings import atomic_write_json

log = logging.getLogger(__name__)

OPENAI_OAUTH_AUTHORIZE_URL = "https://auth.openai.com/oauth/authorize"
OPENAI_OAUTH_TOKEN_URL = "https://auth.openai.com/oauth/token"
OPENAI_OAUTH_REVOKE_URL = "https://auth.openai.com/oauth/revoke"
OPENAI_OAUTH_CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
OPENAI_OAUTH_REDIRECT_URI = "http://localhost:1455/auth/callback"
OPENAI_OAUTH_SCOPES = "openid profile email offline_access"
OPENAI_OAUTH_EXTRA_PARAMS = {
    "id_token_add_organizations": "true",
    "codex_cli_simplified_flow": "true",
    "originator": "codex_cli_rs",
}
_PENDING_TTL_S = 600.0
_REFRESH_SKEW_S = 60.0
_QUERY_SECRET_RE = re.compile(
    r"(?i)((?:[?&]|\b)(?:code|state|access_token|refresh_token|id_token)=)"
    r"[^&\s\"']+"
)


def redact_query_secrets(text: str) -> str:
    """Mask OAuth codes/tokens that might appear in an access-log URL."""
    return _QUERY_SECRET_RE.sub(r"\1[REDACTED]", text)


class SensitiveAccessLogFilter(logging.Filter):
    """Keep OAuth callback codes/states out of uvicorn access logs."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            message = record.getMessage()
        except Exception:  # noqa: BLE001 - never drop a log record on redaction
            return True
        redacted = redact_query_secrets(message)
        if redacted != message:
            record.msg = redacted
            record.args = ()
        return True


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(64)
    challenge = _b64url(hashlib.sha256(verifier.encode("ascii")).digest())
    return verifier, challenge


def _decode_jwt_claims(token: str | None) -> dict[str, Any]:
    """Read display claims from an id_token; never used for authorization."""
    if not isinstance(token, str) or token.count(".") < 2:
        return {}
    payload = token.split(".", 2)[1]
    try:
        padded = payload + "=" * (-len(payload) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        claims = json.loads(raw.decode("utf-8"))
    except Exception:  # noqa: BLE001 - malformed claims are not fatal
        return {}
    return claims if isinstance(claims, dict) else {}


def _claims_identity(id_token: str | None) -> dict[str, str | None]:
    claims = _decode_jwt_claims(id_token)
    auth = claims.get("https://api.openai.com/auth")
    if not isinstance(auth, dict):
        auth = {}
    account_id = (
        auth.get("chatgpt_account_id")
        or claims.get("chatgpt_account_id")
        or auth.get("account_id")
    )
    plan = auth.get("chatgpt_plan_type") or claims.get("chatgpt_plan_type")
    email = claims.get("email")
    return {
        "account_id": str(account_id) if isinstance(account_id, str) and account_id else None,
        "plan": str(plan) if isinstance(plan, str) and plan else None,
        "email": str(email) if isinstance(email, str) and email else None,
    }


def mask_email(value: str | None) -> str | None:
    if not value or "@" not in value:
        return None
    local, _, domain = value.partition("@")
    if not local or not domain:
        return None
    return f"{local[0]}***@{domain}"


def mask_account_id(value: str | None) -> str | None:
    if not value:
        return None
    if len(value) <= 4:
        return "***"
    return f"***{value[-4:]}"


@dataclass
class OpenAIOAuthConfig:
    client_id: str = OPENAI_OAUTH_CLIENT_ID
    authorize_url: str = OPENAI_OAUTH_AUTHORIZE_URL
    token_url: str = OPENAI_OAUTH_TOKEN_URL
    revoke_url: str = OPENAI_OAUTH_REVOKE_URL
    redirect_uri: str = OPENAI_OAUTH_REDIRECT_URI
    scopes: str = OPENAI_OAUTH_SCOPES
    extra_params: dict[str, str] = field(
        default_factory=lambda: dict(OPENAI_OAUTH_EXTRA_PARAMS)
    )


@dataclass
class OAuthCredentials:
    access_token: str | None
    refresh_token: str | None
    id_token: str | None
    expires_at: float
    token_type: str = "Bearer"
    scope: str | None = None
    account_id: str | None = None
    email: str | None = None
    plan: str | None = None
    needs_reauth: bool = False


def openai_reauth_error(
    message: str = "OpenAI account needs re-authorization; sign in again in the dashboard.",
) -> OpenAIError:
    return OpenAIError(
        message,
        status_code=401,
        error_type="invalid_request_error",
        code="openai_reauth_required",
    )


def openai_not_configured_error() -> OpenAIError:
    return OpenAIError(
        "OpenAI account is not signed in; sign in from the dashboard.",
        status_code=401,
        error_type="invalid_request_error",
        code="openai_not_configured",
    )


class OpenAIOAuthManager:
    """Owns the single ChatGPT OAuth account, its tokens and login flow."""

    def __init__(
        self,
        path: str,
        settings: Any,
        config: OpenAIOAuthConfig | None = None,
    ) -> None:
        self.path = Path(path).expanduser() if path else None
        self.settings = settings
        self.config = config or OpenAIOAuthConfig()
        self.credentials: OAuthCredentials | None = None
        self._load_error: str | None = None
        self._pending: dict[str, Any] | None = None
        self._refresh_lock = asyncio.Lock()
        self._client: httpx.AsyncClient | None = None
        self._client_proxy: str | None = None
        self._retired_clients: list[httpx.AsyncClient] = []
        self._listener: asyncio.AbstractServer | None = None
        self._listener_task: asyncio.Task[None] | None = None
        self._listener_result: dict[str, Any] | None = None
        self._load()

    # -- persistence -----------------------------------------------------

    def _load(self) -> None:
        if self.path is None or not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError("credentials must be an object")
            access = raw.get("access_token")
            refresh = raw.get("refresh_token")
            id_token = raw.get("id_token")
            for name, value in (
                ("access_token", access), ("refresh_token", refresh), ("id_token", id_token),
            ):
                if value is not None and (not isinstance(value, str) or not value):
                    raise ValueError(f"{name} must be a non-empty string")
            expires_at = raw.get("expires_at")
            if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
                raise ValueError("expires_at must be a number")
            if access is None and refresh is None:
                raise ValueError("credentials contain no token")
            self.credentials = OAuthCredentials(
                access_token=access,
                refresh_token=refresh,
                id_token=id_token,
                expires_at=float(expires_at),
                token_type=str(raw.get("token_type") or "Bearer"),
                scope=raw.get("scope") if isinstance(raw.get("scope"), str) else None,
                account_id=raw.get("account_id") if isinstance(raw.get("account_id"), str) else None,
                email=raw.get("email") if isinstance(raw.get("email"), str) else None,
                plan=raw.get("plan") if isinstance(raw.get("plan"), str) else None,
                needs_reauth=bool(raw.get("needs_reauth", False)),
            )
        except (OSError, ValueError, TypeError) as exc:
            self._load_error = "stored OpenAI credentials are unreadable; sign in again"
            log.warning("ignored unreadable OpenAI credentials at %s: %s", self.path, type(exc).__name__)

    def _save(self) -> None:
        if self.path is None or self.credentials is None:
            return
        creds = self.credentials
        atomic_write_json(self.path, {
            "version": 1,
            "access_token": creds.access_token,
            "refresh_token": creds.refresh_token,
            "id_token": creds.id_token,
            "expires_at": creds.expires_at,
            "token_type": creds.token_type,
            "scope": creds.scope,
            "account_id": creds.account_id,
            "email": creds.email,
            "plan": creds.plan,
            "needs_reauth": creds.needs_reauth,
        })

    # -- status ----------------------------------------------------------

    @property
    def signed_in(self) -> bool:
        creds = self.credentials
        return bool(creds and not creds.needs_reauth and (creds.access_token or creds.refresh_token))

    def account_snapshot(self) -> dict[str, Any]:
        creds = self.credentials
        if creds is None:
            status = "signed_out"
        elif creds.needs_reauth:
            status = "reauth_required"
        else:
            status = "ok"
        expires_in = None
        if creds is not None:
            expires_in = max(0, int(creds.expires_at - time.time()))
        return {
            "status": status,
            "signed_in": self.signed_in,
            "email": mask_email(creds.email) if creds else None,
            "account_id": mask_account_id(creds.account_id) if creds else None,
            "plan": creds.plan if creds else None,
            "expires_at": creds.expires_at if creds else None,
            "expires_in_s": expires_in,
        }

    def _require_credentials(self) -> OAuthCredentials:
        creds = self.credentials
        if creds is None:
            raise openai_not_configured_error()
        if creds.needs_reauth:
            raise openai_reauth_error()
        return creds

    # -- HTTP client -----------------------------------------------------

    def _proxy_url(self) -> str:
        value = self.settings.limits.get("proxy_url") if self.settings else None
        return str(value or "")

    def _get_client(self) -> httpx.AsyncClient:
        proxy = self._proxy_url()
        if self._client is None or self._client_proxy != proxy:
            if self._client is not None:
                self._retired_clients.append(self._client)
            kwargs: dict[str, Any] = {"trust_env": False}
            if proxy:
                kwargs["proxy"] = proxy
            self._client = httpx.AsyncClient(**kwargs)
            self._client_proxy = proxy
        return self._client

    def _timeout(self) -> float:
        limits = self.settings.limits if self.settings else {}
        return float(limits.get("refresh_timeout_s", 15.0))

    # -- login flow ------------------------------------------------------

    def begin_login(self) -> dict[str, Any]:
        state = secrets.token_urlsafe(24)
        verifier, challenge = _pkce_pair()
        params: dict[str, str] = {
            "response_type": "code",
            "client_id": self.config.client_id,
            "redirect_uri": self.config.redirect_uri,
            "scope": self.config.scopes,
            "state": state,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
        params.update(self.config.extra_params)
        separator = "&" if "?" in self.config.authorize_url else "?"
        authorize_url = f"{self.config.authorize_url}{separator}{urlencode(params)}"
        self._pending = {
            "state": state,
            "verifier": verifier,
            "created": time.monotonic(),
            "authorize_url": authorize_url,
        }
        return {
            "authorize_url": authorize_url,
            "state": state,
            "redirect_uri": self.config.redirect_uri,
            "manual": True,
        }

    def _pending_flow(self, state: str | None) -> dict[str, Any]:
        pending = self._pending
        if pending is None:
            raise OpenAIError(
                "Start the OpenAI login again; the pending authorization expired or was replaced.",
                status_code=400,
                error_type="invalid_request_error",
                code="oauth_state_invalid",
            )
        if time.monotonic() - float(pending["created"]) > _PENDING_TTL_S:
            self._pending = None
            raise OpenAIError(
                "Start the OpenAI login again; the pending authorization expired.",
                status_code=400,
                error_type="invalid_request_error",
                code="oauth_state_invalid",
            )
        if state is not None and not secrets.compare_digest(str(state), str(pending["state"])):
            raise OpenAIError(
                "OpenAI OAuth state did not match; start the login again.",
                status_code=400,
                error_type="invalid_request_error",
                code="oauth_state_invalid",
            )
        return pending

    async def complete_login(
        self,
        *,
        callback_url: str | None = None,
        code: str | None = None,
        state: str | None = None,
    ) -> dict[str, Any]:
        """Exchange an authorization code and persist the signed-in account."""
        if callback_url:
            try:
                parsed = urlsplit(callback_url.strip())
                query = parse_qs(parsed.query)
            except ValueError as exc:
                raise OpenAIError(
                    "Invalid OpenAI callback URL.", status_code=400,
                    error_type="invalid_request_error", code="oauth_callback_invalid",
                ) from exc
            if query.get("error"):
                raise OpenAIError(
                    f"OpenAI login was not approved: {query['error'][0][:100]}",
                    status_code=400,
                    error_type="invalid_request_error",
                    code="oauth_denied",
                )
            code = (query.get("code") or [None])[0]
            state = (query.get("state") or [None])[0]
        if not isinstance(code, str) or not code.strip():
            raise OpenAIError(
                "Authorization code is missing from the callback.",
                status_code=400,
                error_type="invalid_request_error",
                code="oauth_code_missing",
            )
        pending = self._pending_flow(state)
        timeout = self._timeout()
        form = {
            "grant_type": "authorization_code",
            "client_id": self.config.client_id,
            "code": code.strip(),
            "redirect_uri": self.config.redirect_uri,
            "code_verifier": pending["verifier"],
        }
        try:
            response = await self._get_client().post(
                self.config.token_url, data=form, timeout=timeout,
            )
        except httpx.TimeoutException as exc:
            raise OpenAIError(
                "OpenAI token exchange timed out.", status_code=504,
                error_type="server_error", code="oauth_exchange_failed",
            ) from exc
        except (httpx.HTTPError, OSError) as exc:
            raise OpenAIError(
                "Cannot reach the OpenAI token endpoint.", status_code=502,
                error_type="upstream_error", code="oauth_exchange_failed",
            ) from exc
        if response.status_code != 200:
            log.warning("OpenAI token exchange failed with HTTP %s", response.status_code)
            raise OpenAIError(
                f"OpenAI rejected the authorization code (HTTP {response.status_code}).",
                status_code=400,
                error_type="invalid_request_error",
                code="oauth_exchange_failed",
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise OpenAIError(
                "OpenAI token endpoint returned invalid JSON.", status_code=502,
                error_type="upstream_error", code="oauth_exchange_failed",
            ) from exc
        creds = self._credentials_from_token_payload(payload, previous=None)
        if creds is None:
            raise OpenAIError(
                "OpenAI token response did not contain an access token.",
                status_code=502, error_type="upstream_error", code="oauth_exchange_failed",
            )
        self.credentials = creds
        self._pending = None
        self._load_error = None
        try:
            self._save()
        except OSError as exc:
            self.credentials = None
            raise OpenAIError(
                "Cannot persist OpenAI credentials.", status_code=500,
                error_type="server_error", code="oauth_persistence_failed",
            ) from exc
        if self._listener is not None:
            # Close after the active callback response has been written.
            asyncio.create_task(self.close_listener())
        log.info("OpenAI account signed in through OAuth")
        return self.account_snapshot()

    def _credentials_from_token_payload(
        self, payload: Any, *, previous: OAuthCredentials | None,
    ) -> OAuthCredentials | None:
        if not isinstance(payload, dict):
            return None
        access = payload.get("access_token")
        if not isinstance(access, str) or not access:
            return None
        refresh = payload.get("refresh_token")
        if not isinstance(refresh, str) or not refresh:
            refresh = previous.refresh_token if previous else None
        id_token = payload.get("id_token")
        if not isinstance(id_token, str) or not id_token:
            id_token = previous.id_token if previous else None
        expires_in = payload.get("expires_in")
        if isinstance(expires_in, bool) or not isinstance(expires_in, (int, float)):
            expires_in = 3600.0
        identity = _claims_identity(id_token)
        account_id = identity["account_id"] or (previous.account_id if previous else None)
        email = identity["email"] or (previous.email if previous else None)
        plan = identity["plan"] or (previous.plan if previous else None)
        scope = payload.get("scope")
        if not isinstance(scope, str):
            scope = previous.scope if previous else None
        token_type = payload.get("token_type")
        if not isinstance(token_type, str) or not token_type:
            token_type = "Bearer"
        return OAuthCredentials(
            access_token=access,
            refresh_token=refresh,
            id_token=id_token,
            expires_at=time.time() + float(expires_in),
            token_type=token_type,
            scope=scope,
            account_id=account_id,
            email=email,
            plan=plan,
            needs_reauth=False,
        )

    # -- refresh ---------------------------------------------------------

    def _mark_reauth(self) -> None:
        if self.credentials is not None and not self.credentials.needs_reauth:
            self.credentials.needs_reauth = True
            try:
                self._save()
            except OSError:
                log.warning("cannot persist OpenAI re-authorization state")

    def mark_reauth(self) -> None:
        """Mark stored credentials as needing an explicit dashboard re-login."""
        self._mark_reauth()

    async def refresh(self, *, force: bool = False) -> OAuthCredentials:
        """Refresh the token once, serialized across concurrent requests."""
        async with self._refresh_lock:
            creds = self._require_credentials()
            if (
                not force
                and creds.access_token
                and time.time() < creds.expires_at - _REFRESH_SKEW_S
            ):
                return creds
            if not creds.refresh_token:
                self._mark_reauth()
                raise openai_reauth_error()
            form = {
                "grant_type": "refresh_token",
                "refresh_token": creds.refresh_token,
                "client_id": self.config.client_id,
            }
            timeout = self._timeout()
            try:
                response = await self._get_client().post(
                    self.config.token_url, data=form, timeout=timeout,
                )
            except httpx.TimeoutException as exc:
                raise OpenAIError(
                    "OpenAI token refresh timed out.", status_code=504,
                    error_type="server_error", code="openai_token_refresh_failed",
                ) from exc
            except (httpx.HTTPError, OSError) as exc:
                raise OpenAIError(
                    "Cannot reach the OpenAI token endpoint.", status_code=502,
                    error_type="upstream_error", code="openai_token_refresh_failed",
                ) from exc
            if response.status_code in (400, 401, 403):
                log.warning(
                    "OpenAI token refresh rejected with HTTP %s; re-authorization required",
                    response.status_code,
                )
                self._mark_reauth()
                raise openai_reauth_error()
            if response.status_code != 200:
                raise OpenAIError(
                    f"OpenAI token refresh failed with HTTP {response.status_code}.",
                    status_code=502,
                    error_type="upstream_error",
                    code="openai_token_refresh_failed",
                )
            try:
                payload = response.json()
            except ValueError as exc:
                raise OpenAIError(
                    "OpenAI token endpoint returned invalid JSON.",
                    status_code=502, error_type="upstream_error",
                    code="openai_token_refresh_failed",
                ) from exc
            updated = self._credentials_from_token_payload(payload, previous=creds)
            if updated is None:
                raise OpenAIError(
                    "OpenAI token refresh response did not contain an access token.",
                    status_code=502, error_type="upstream_error",
                    code="openai_token_refresh_failed",
                )
            self.credentials = updated
            try:
                self._save()
            except OSError as exc:
                self.credentials = creds
                raise OpenAIError(
                    "Cannot persist refreshed OpenAI credentials.",
                    status_code=500, error_type="server_error",
                    code="oauth_persistence_failed",
                ) from exc
            return updated

    async def access_token(self, *, force_refresh: bool = False) -> str:
        """Return a usable access token, refreshing before expiry when needed."""
        creds = self._require_credentials()
        if not force_refresh and creds.access_token and time.time() < creds.expires_at - _REFRESH_SKEW_S:
            return creds.access_token
        refreshed = await self.refresh(force=force_refresh)
        assert refreshed.access_token is not None
        return refreshed.access_token

    # -- logout ----------------------------------------------------------

    async def logout(self) -> dict[str, Any]:
        """Delete local credentials and best-effort revoke the refresh token."""
        creds = self.credentials
        self.credentials = None
        self._pending = None
        await self.close_listener()
        if self.path is not None:
            try:
                self.path.unlink()
            except FileNotFoundError:
                pass
            except OSError as exc:
                log.warning("cannot delete OpenAI credentials file: %s", type(exc).__name__)
        if creds is not None and creds.refresh_token:
            try:
                await self._get_client().post(
                    self.config.revoke_url,
                    data={
                        "token": creds.refresh_token,
                        "token_type_hint": "refresh_token",
                        "client_id": self.config.client_id,
                    },
                    timeout=min(10.0, self._timeout()),
                )
            except Exception:  # noqa: BLE001 - local logout must still succeed
                log.info("OpenAI token revocation was not confirmed")
        log.info("OpenAI account signed out")
        return self.account_snapshot()

    # -- loopback callback listener -------------------------------------

    def _loopback_target(self) -> tuple[str, int, str] | None:
        try:
            parsed = urlsplit(self.config.redirect_uri)
        except ValueError:
            return None
        if parsed.scheme != "http" or parsed.hostname not in {"localhost", "127.0.0.1"}:
            return None
        try:
            port = parsed.port or 80
        except ValueError:
            return None
        return "127.0.0.1", port, parsed.path or "/"

    async def start_listener(self) -> dict[str, Any]:
        """Start the temporary loopback callback listener when applicable."""
        target = self._loopback_target()
        if target is None:
            return {
                "ok": True,
                "mode": "external",
                "error": None,
                "detail": "complete login via the intercept callback or paste the callback URL",
            }
        host, port, _path = target
        if self._listener is not None:
            return {"ok": True, "mode": "loopback", "error": None}
        try:
            self._listener = await asyncio.start_server(
                self._handle_loopback, host, port,
            )
        except OSError as exc:
            log.warning("OpenAI OAuth loopback listener could not bind %s:%s: %s", host, port, exc)
            self._listener_result = {
                "ok": False,
                "mode": "loopback",
                "error": (
                    f"cannot listen on {host}:{port}; paste the callback URL after login"
                ),
            }
            return dict(self._listener_result)
        self._listener_result = {"ok": True, "mode": "loopback", "error": None}
        self._listener_task = asyncio.create_task(self._expire_pending())
        return dict(self._listener_result)

    async def _expire_pending(self) -> None:
        try:
            await asyncio.sleep(_PENDING_TTL_S)
            if self._pending is not None and (
                time.monotonic() - float(self._pending.get("created", 0)) >= _PENDING_TTL_S
            ):
                self._pending = None
            await self.close_listener()
        except asyncio.CancelledError:
            pass

    async def _handle_loopback(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        status = "400 Bad Request"
        message = "OpenAI login failed."
        try:
            try:
                raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
            except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError):
                raw = b""
            first_line = raw.split(b"\r\n", 1)[0].decode("latin-1", errors="replace")
            parts = first_line.split(" ")
            if len(parts) >= 2 and parts[0] == "GET":
                request_target = parts[1]
                try:
                    snapshot = await self.complete_login(
                        callback_url=f"http://localhost{request_target}",
                    )
                except OpenAIError as exc:
                    message = html.escape(exc.message)
                else:
                    status = "200 OK"
                    message = (
                        "OpenAI login succeeded for "
                        f"{html.escape(str(snapshot.get('email') or 'the account'))}. "
                        "You can close this window."
                    )
            else:
                message = "Invalid callback request."
            body = (
                "<!DOCTYPE html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">"
                "<title>OpenAI 登录</title></head><body style=\"font-family:sans-serif;"
                "padding:32px;background:#0d1117;color:#e6edf3\">"
                f"<h1>OpenAI 账号登录</h1><p>{message}</p></body></html>"
            ).encode("utf-8")
            headers = (
                f"HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n"
            ).encode("ascii")
            writer.write(headers + body)
            await writer.drain()
        except Exception:  # noqa: BLE001 - callback server must never crash router
            log.warning("OpenAI OAuth callback handling failed")
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass

    async def close_listener(self) -> None:
        server, self._listener = self._listener, None
        task, self._listener_task = self._listener_task, None
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        if server is not None:
            server.close()
            try:
                await server.wait_closed()
            except Exception:  # noqa: BLE001
                pass

    async def close(self) -> None:
        await self.close_listener()
        clients = list(self._retired_clients)
        self._retired_clients.clear()
        if self._client is not None:
            clients.append(self._client)
            self._client = None
        for client in clients:
            try:
                await client.aclose()
            except Exception:  # noqa: BLE001
                pass
