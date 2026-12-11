from __future__ import annotations

from typing import Any

import httpx
import pytest

from nim_openai.adapter import ChatRequest
from nim_openai.config import Config
from nim_openai.openapi import build_openapi
from nim_openai.server import create_app


class FakeBackend:
    async def models(self) -> list[dict[str, Any]]:
        return [
            {
                "id": "playground/moonshotai/kimi-k3.1-pro",
                "object": "model",
                "created": 0,
                "owned_by": "moonshotai",
            }
        ]

    async def health(self) -> dict[str, Any]:
        return {"ok": True, "backend": "fake"}

    async def open_stream(self, req):  # pragma: no cover - not used here
        raise AssertionError("not used")

    async def complete(self, req, *, timings=None):  # pragma: no cover - not used here
        raise AssertionError("not used")

    async def close(self) -> None:
        pass


@pytest.fixture(scope="module")
def spec() -> dict[str, Any]:
    return build_openapi(Config())


def test_document_shape(spec: dict[str, Any]) -> None:
    assert spec["openapi"].startswith("3.")
    assert spec["info"]["title"]
    assert spec["info"]["version"]
    assert spec["servers"][0]["url"] == "http://127.0.0.1:8000"


def test_all_public_endpoints_are_documented(spec: dict[str, Any]) -> None:
    documented = set(spec["paths"])
    assert {
        "/v1/models",
        "/v1/chat/completions",
        "/healthz",
        "/",
    } <= documented
    for path, operations in spec["paths"].items():
        assert operations, path
        for method, operation in operations.items():
            assert method in {"get", "post", "put", "patch", "delete"}, path
            assert operation.get("responses"), f"{method} {path} has no responses"
            assert operation.get("operationId"), f"{method} {path} has no operationId"


def test_chat_request_schema_matches_the_pydantic_model(
    spec: dict[str, Any],
) -> None:
    schema = spec["components"]["schemas"]["ChatCompletionRequest"]
    documented = set(schema["properties"])
    implemented = set(ChatRequest.model_fields)
    assert documented == implemented, (
        f"OpenAPI is missing {sorted(implemented - documented)} and "
        f"documents unknown {sorted(documented - implemented)}"
    )
    assert set(schema["required"]) == {"model", "messages"}


def test_chat_endpoint_documents_stream_and_json(spec: dict[str, Any]) -> None:
    operation = spec["paths"]["/v1/chat/completions"]["post"]
    content = operation["responses"]["200"]["content"]
    assert set(content) == {"application/json", "text/event-stream"}
    stream_schema = content["text/event-stream"]["schema"]
    assert stream_schema["type"] == "string"
    session = next(
        param for param in operation["parameters"]
        if param["name"] == "x-opencode-session"
    )
    assert session["in"] == "header"
    assert session["schema"]["maxLength"] == 200


def test_error_responses_cover_the_implemented_codes(spec: dict[str, Any]) -> None:
    responses = spec["paths"]["/v1/chat/completions"]["post"]["responses"]
    for status in ("400", "401", "429", "502", "503", "504"):
        assert status in responses, status

    codes = set(
        spec["components"]["schemas"]["ErrorResponse"]["properties"]["error"][
            "properties"
        ]["code"]["enum"]
    )
    assert {
        "unsupported_feature",
        "captcha_unavailable",
        "captcha_challenge_required",
        "upstream_bad_request",
        "upstream_timeout",
        "rate_limit_exceeded",
    } <= codes


def test_every_ref_resolves(spec: dict[str, Any]) -> None:
    def walk(node: Any, path: str = "#") -> list[str]:
        if isinstance(node, dict):
            refs: list[str] = []
            ref = node.get("$ref")
            if isinstance(ref, str):
                refs.append(ref)
            for key, value in node.items():
                if key != "$ref":
                    refs.extend(walk(value, f"{path}/{key}"))
            return refs
        if isinstance(node, list):
            refs = []
            for index, value in enumerate(node):
                refs.extend(walk(value, f"{path}/{index}"))
            return refs
        return []

    broken: list[str] = []
    for ref in walk(spec):
        if not ref.startswith("#/"):
            continue
        target: Any = spec
        for part in ref[2:].split("/"):
            if not isinstance(target, dict) or part not in target:
                broken.append(ref)
                break
            target = target[part]
    assert not broken, broken


@pytest.mark.asyncio
async def test_openapi_and_docs_are_served() -> None:
    app = create_app(Config(), backend=FakeBackend())
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test"
    ) as client:
        spec_response = await client.get("/openapi.json")
        docs = await client.get("/docs")
        redoc = await client.get("/redoc")
        index = await client.get("/")

    assert spec_response.status_code == 200
    assert spec_response.json()["paths"]["/v1/chat/completions"]
    assert docs.status_code == 200
    assert "swagger-ui" in docs.text
    assert redoc.status_code == 200
    assert "redoc" in redoc.text
    assert "/openapi.json" in index.json()["endpoints"]
