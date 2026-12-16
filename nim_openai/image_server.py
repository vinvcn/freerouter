"""HTTP surface for the isolated OpenAI-style image provider."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from contextlib import asynccontextmanager
from typing import Any, TypeVar

from http.cookies import SimpleCookie
from urllib.parse import urlsplit

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import FileResponse, HTMLResponse, JSONResponse, Response
from starlette.routing import Route

from .drain import Barrier, evidence
from .errors import InvalidRequest, OpenAIError
from .image_api import image_data_url
from .image_dashboard import DASHBOARD_HTML
from .image_provider import ImageProvider
from .image_resources import ResourceMonitor


def error_response(exc: OpenAIError) -> JSONResponse:
    return JSONResponse(
        exc.to_dict(),
        status_code=int(getattr(exc, "status_code_for_response", exc.status_code)),
    )


async def body_json(request: Request) -> dict[str, Any]:
    try:
        body = await request.json()
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidRequest(f"invalid JSON body: {exc}") from exc
    if not isinstance(body, dict):
        raise InvalidRequest("request body must be a JSON object")
    return body


async def edit_body(request: Request) -> dict[str, Any]:
    if request.headers.get("content-type", "").startswith(
        ("multipart/form-data", "application/x-www-form-urlencoded")
    ):
        form = await request.form()
        body = {key: value for key, value in form.items() if isinstance(value, str)}
        for key in ("n", "steps", "reference"):
            if key in body:
                try:
                    body[key] = int(body[key])
                except (TypeError, ValueError) as exc:
                    raise InvalidRequest(f"{key} must be an integer") from exc
        upload = form.get("image")
        if (
            upload is not None
            and not isinstance(upload, str)
            and getattr(upload, "filename", "")
        ):
            data = await upload.read(10 * 1024 * 1024 + 1)
            body["image"] = image_data_url(data, getattr(upload, "filename", "image"))
        return body
    return await body_json(request)


def same_origin(request: Request) -> None:
    fetch_site = request.headers.get("sec-fetch-site", "").lower()
    origin = request.headers.get("origin")
    if fetch_site in {"cross-site", "same-site"} or (
        origin and urlsplit(origin).netloc != request.headers.get("host")
    ):
        raise OpenAIError(
            "cross-site image provider requests are not allowed",
            status_code=403,
            code="cross_site_forbidden",
        )


T = TypeVar("T")


async def run_until_disconnect(request: Request, operation: Awaitable[T]) -> T:
    task = asyncio.create_task(operation)
    try:
        while not task.done():
            if await request.is_disconnected():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                raise asyncio.CancelledError
            await asyncio.sleep(0.05)
        return task.result()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


def route(name: str):
    async def endpoint(request: Request) -> Response:
        provider: ImageProvider = request.app.state.provider
        try:
            if name in {"generate", "edit", "control", "login"}:
                same_origin(request)
            cookies = SimpleCookie(request.headers.get("cookie", ""))
            session = cookies.get("nim_image_session")
            if name in {
                "models",
                "health",
                "metrics",
                "resources",
                "state",
                "control",
            }:
                provider.dashboard_auth(
                    request.headers.get("authorization"),
                    session.value if session else None,
                )
            elif name not in {"login", "index"}:
                provider.dashboard_auth(
                    request.headers.get("authorization"),
                    session.value if session else None,
                )
            if name == "login":
                token = provider.login(str((await body_json(request)).get("key") or ""))
                response = JSONResponse({"ok": True})
                response.set_cookie(
                    "nim_image_session",
                    token,
                    httponly=True,
                    samesite="strict",
                    secure=False,
                    max_age=provider.session_ttl_s,
                    path="/",
                )
                return response
            if name == "index":
                return HTMLResponse(
                    DASHBOARD_HTML.replace("__IMAGE_API_PREFIX__", "").replace(
                        "__IMAGE_EMBEDDED__", "false"
                    )
                )
            if name == "models":
                return JSONResponse({"object": "list", "data": provider.models()})
            if name == "generate":
                body = await body_json(request)
                return JSONResponse(
                    await run_until_disconnect(
                        request, provider.generate(body, editing=False)
                    )
                )
            if name == "edit":
                body = await edit_body(request)
                return JSONResponse(
                    await run_until_disconnect(
                        request, provider.generate(body, editing=True)
                    )
                )
            if name == "health":
                return JSONResponse(await provider.health())
            if name == "metrics":
                proof = evidence(request.app.state.drain_role)
                if proof and provider.workers:
                    proof["drain"]["worker_ports"] = sorted(
                        urlsplit(worker.base_url).port for worker in provider.workers
                    )
                return JSONResponse({**provider.metrics.snapshot(), **proof})
            if name == "resources":
                return JSONResponse(
                    await provider.resources(request.app.state.resources.snapshot())
                )
            if name == "state":
                return JSONResponse(provider.state())
            if name == "control":
                return JSONResponse(await provider.control(await body_json(request)))
            if name == "file":
                path = provider.store.resolve(request.path_params["name"])
                return FileResponse(
                    path,
                    media_type="image/png" if path.suffix == ".png" else "image/jpeg",
                    headers={"cache-control": "private, max-age=3600"},
                )
            raise AssertionError(name)
        except OpenAIError as exc:
            return error_response(exc)
        except Exception:
            request.app.state.logger.exception(
                "image provider endpoint failed: %s", name
            )
            return error_response(OpenAIError("internal server error"))

    return endpoint


def create_image_app(provider: ImageProvider, *, chrome_profile: str) -> Starlette:
    import logging

    @asynccontextmanager
    async def lifespan(app: Starlette):
        await provider.startup()
        app.state.resources.start()
        try:
            yield
        finally:
            app.state.resources.close()
            await provider.close()

    role = "frontend" if getattr(provider, "workers", None) else "worker"
    # Health inspects live pages and the frontend can forward both reads.
    active_reads = [Middleware(Barrier, role=role, protect_reads=True)]
    app = Starlette(
        routes=[
            Route("/", route("index"), methods=["GET"]),
            Route("/api/session", route("login"), methods=["POST"]),
            Route("/v1/models", route("models"), methods=["GET"]),
            Route("/v1/images/generations", route("generate"), methods=["POST"]),
            Route("/v1/images/edits", route("edit"), methods=["POST"]),
            Route("/v1/images/files/{name}", route("file"), methods=["GET"]),
            Route("/health", route("health"), methods=["GET"], middleware=active_reads),
            Route("/healthz", route("health"), methods=["GET"], middleware=active_reads),
            Route("/metrics", route("metrics"), methods=["GET"]),
            Route("/api/resources", route("resources"), methods=["GET"], middleware=active_reads),
            Route("/api/state", route("state"), methods=["GET"]),
            Route("/api/models/action", route("control"), methods=["POST"]),
        ],
        lifespan=lifespan,
    )
    app.state.drain_role = role
    app.add_middleware(Barrier, role=app.state.drain_role)
    app.state.provider = provider
    app.state.resources = ResourceMonitor(chrome_profile.split(","))
    app.state.logger = logging.getLogger("nim_openai.image_server")
    return app
