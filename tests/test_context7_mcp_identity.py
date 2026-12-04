from __future__ import annotations

import hashlib
import hmac
import multiprocessing

import pytest

from context7_mcp.identity import (
    cache_key,
    canonical_json,
    content_hash,
    load_or_create_secret,
    principal_id,
)
from context7_mcp.results import classify_result, stale_result


SECRET = bytes(range(32))
ARGS = {"query": "How to cache", "libraryId": "/org/docs"}


def identity(**overrides):
    values = {
        "endpoint": "https://mcp.context7.com/mcp",
        "principal": "principal-one",
        "tool_name": "query-docs",
        "arguments": ARGS,
    }
    values.update(overrides)
    return cache_key(SECRET, **values)


def test_cache_key_canonicalizes_object_order_only():
    reversed_args = dict(reversed(list(ARGS.items())))
    assert identity(arguments=reversed_args) == identity()
    for args in (
        {**ARGS, "query": "How to cache "},
        {**ARGS, "query": "how to cache"},
        {**ARGS, "language": "Python"},
        {**ARGS, "version": "latest"},
        {**ARGS, "version": "2.0"},
    ):
        assert identity(arguments=args) != identity()
    assert identity(tool_name="resolve-library-id") != identity()
    assert identity(endpoint="https://example.test/mcp") != identity()
    assert identity(principal="principal-two") != identity()


def test_principal_is_keyed_and_does_not_store_credential():
    credential = "synthetic-secret-api-key"
    first = principal_id(SECRET, credential)
    assert first == hmac.new(SECRET, credential.encode(), hashlib.sha256).hexdigest()
    assert credential not in first
    assert first != principal_id(bytes(reversed(SECRET)), credential)
    assert first != principal_id(SECRET, "other-key")
    assert principal_id(SECRET, None) == principal_id(SECRET, "")


def test_secret_is_private_and_reused(tmp_path):
    path = tmp_path / "private" / "secret"
    secret = load_or_create_secret(path)
    assert len(secret) == 32
    assert path.stat().st_mode & 0o777 == 0o600
    assert path.parent.stat().st_mode & 0o777 == 0o700
    path.chmod(0o644)
    assert load_or_create_secret(path) == secret
    assert path.stat().st_mode & 0o777 == 0o600
    path.write_text("not-hex", encoding="ascii")
    with pytest.raises(ValueError, match="HMAC"):
        load_or_create_secret(path)


def _secret_worker(path, start, output):
    start.wait()
    try:
        output.put(("ok", load_or_create_secret(path).hex()))
    except Exception as exc:
        output.put(("error", f"{type(exc).__name__}: {exc}"))


def test_existing_parent_directory_permissions_are_preserved(tmp_path):
    parent = tmp_path / "shared"
    parent.mkdir(mode=0o755)
    parent.chmod(0o755)
    load_or_create_secret(parent / "secret")
    assert parent.stat().st_mode & 0o777 == 0o755
    assert (parent / "secret").stat().st_mode & 0o777 == 0o600


def test_concurrent_secret_creation_publishes_one_complete_value(tmp_path):
    path = tmp_path / "private" / "secret"
    context = multiprocessing.get_context("fork")
    start = context.Barrier(2)
    output = context.Queue()
    workers = [context.Process(target=_secret_worker, args=(path, start, output)) for _ in range(2)]
    for worker in workers:
        worker.start()
    results = [output.get(timeout=5) for _ in workers]
    for worker in workers:
        worker.join(timeout=5)
        assert worker.exitcode == 0
    assert all(kind == "ok" for kind, _ in results), results
    assert len({value for _, value in results}) == 1
    assert path.stat().st_mode & 0o777 == 0o600


def result(text="current documentation", **extra):
    return {"content": [{"type": "text", "text": text}], **extra}


def test_content_hash_excludes_proxy_and_transport_metadata():
    first = result(meta={"session": "one"}, _meta={"trace": "one"})
    second = result(meta={"session": "two"}, _meta={"trace": "two"})
    assert content_hash(first) == content_hash(second)
    assert content_hash(first).startswith("sha256:")
    assert content_hash(first) != content_hash(result("new documentation"))
    stale = stale_result(first, fetched_at=100, reason="TimeoutError")
    assert stale != first
    assert stale["content"][1] == first["content"][0]
    assert stale["_meta"]["context7Cache"]["status"] == "STALE"


def test_result_classification_does_not_cache_errors_or_pending_content():
    assert classify_result(result()) == "success"
    assert classify_result(result("failure", isError=True)) == "error"
    assert classify_result(result("")) == "empty"
    assert classify_result(result("Documentation not found or not finalized for this library")) == "empty"
    assert classify_result(result("No documentation libraries found matching your query.")) == "empty"
    assert classify_result(result("working", resultType="task")) == "unsupported"
    assert canonical_json({"b": 2, "a": 1}) == '{"a":1,"b":2}'
