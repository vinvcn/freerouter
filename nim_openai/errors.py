from __future__ import annotations

from typing import Any


class OpenAIError(Exception):
    """An error that can be rendered as an OpenAI-style error response."""

    status_code = 500
    error_type = "server_error"
    code: str | None = None

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_type: str | None = None,
        code: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if status_code is not None:
            self.status_code = status_code
        if error_type is not None:
            self.error_type = error_type
        if code is not None:
            self.code = code
        self.headers = headers or {}

    def to_dict(self) -> dict[str, Any]:
        return {
            "error": {
                "message": self.message,
                "type": self.error_type,
                "code": self.code,
            }
        }


class InvalidRequest(OpenAIError):
    status_code = 400
    error_type = "invalid_request_error"


class UnsupportedFeature(InvalidRequest):
    status_code = 400
    error_type = "invalid_request_error"
    code = "unsupported_feature"


class BrowserUnavailable(OpenAIError):
    status_code = 503
    error_type = "server_error"
    code = "browser_unavailable"


class TokenUnavailable(BrowserUnavailable):
    code = "captcha_unavailable"


class CaptchaChallengeRequired(TokenUnavailable):
    code = "captcha_challenge_required"


class UpstreamError(OpenAIError):
    status_code = 502
    error_type = "upstream_error"


class UpstreamHTTPError(UpstreamError):
    def __init__(self, upstream_status: int, body: str) -> None:
        self.upstream_status = upstream_status
        self.body = body
        message = f"upstream HTTP {upstream_status}: {body[:500]}"
        super().__init__(message)

    def is_token_error(self) -> bool:
        low = self.body.lower()
        return "token is invalid" in low or "captcha required" in low

    def is_capacity_error(self) -> bool:
        """Transient gateway/backend capacity failure before streaming starts."""
        return self.upstream_status in (429, 500, 502, 503, 504)

    def is_client_error(self) -> bool:
        return self.upstream_status == 400 and not self.is_token_error()

    def to_dict(self) -> dict[str, Any]:
        error_type = self.error_type
        code = self.code
        if self.upstream_status == 429:
            error_type = "rate_limit_error"
            code = "rate_limit_exceeded"
        elif self.is_capacity_error():
            error_type = "server_error"
            code = "upstream_capacity"
        elif self.is_client_error():
            error_type = "invalid_request_error"
            code = "upstream_bad_request"
        return {
            "error": {
                "message": self.message,
                "type": error_type,
                "code": code,
            }
        }

    @property
    def status_code_for_response(self) -> int:
        if self.upstream_status == 429:
            return 429
        if self.is_capacity_error():
            return 503
        if self.is_client_error():
            return 400
        return 502


class UpstreamTimeout(OpenAIError):
    status_code = 504
    error_type = "timeout_error"
    code = "upstream_timeout"


class UpstreamProtocolError(UpstreamError):
    code = "upstream_protocol_error"
