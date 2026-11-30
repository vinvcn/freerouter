from __future__ import annotations

import httpx

from nim_openai.errors import UpstreamHTTPError, upstream_timeout_error


def test_upstream_http_error_describes_sse_gateway_failure() -> None:
    body = (
        'data:{"type":"about:blank","title":"Service Unavailable",'
        '"status":529,"detail":"Unknown status code [529]",'
        '"cause":"upstream overloaded"}\n\n'
    )
    error = UpstreamHTTPError(529, body)

    assert error.message == "upstream HTTP 529: Unknown status code [529]"
    assert error.body == body
    assert error.is_capacity_error() is True
    assert error.status_code_for_response == 503
    assert error.to_dict()["error"]["code"] == "upstream_capacity"


def test_upstream_http_error_falls_back_to_first_json_message() -> None:
    error = UpstreamHTTPError(
        500, '{"error":{"message":"Pool acquisition timed out"}}'
    )

    assert error.message == "upstream HTTP 500: Pool acquisition timed out"


def test_upstream_http_error_keeps_plain_body() -> None:
    error = UpstreamHTTPError(400, "bad request\n")

    assert error.message == "upstream HTTP 400: bad request"


def test_upstream_timeout_error_reports_phase_and_limit() -> None:
    read = upstream_timeout_error(
        httpx.ReadTimeout(""),
        read_timeout=300.0,
        connect_timeout=15.0,
        stage="non-streaming response",
    )
    assert read.status_code == 504
    assert read.code == "upstream_timeout"
    assert read.message == (
        "upstream read timeout after 300s (non-streaming response)"
    )

    connect = upstream_timeout_error(
        httpx.ConnectTimeout(""),
        read_timeout=300.0,
        connect_timeout=15.0,
    )
    assert connect.message == "upstream connect timeout after 15s"

    pool = upstream_timeout_error(
        httpx.PoolTimeout(""),
        read_timeout=300.0,
        connect_timeout=15.0,
    )
    assert pool.message == "upstream pool timeout after 15s"

    write = upstream_timeout_error(
        httpx.WriteTimeout(""),
        read_timeout=300.0,
        connect_timeout=15.0,
    )
    assert write.message == "upstream write timeout after 300s"
