from __future__ import annotations

from nim_openai.errors import UpstreamHTTPError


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
