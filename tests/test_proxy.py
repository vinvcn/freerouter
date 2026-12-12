from __future__ import annotations

from nim_openai.proxy import DIRECT, cli_args, is_direct, normalized


def test_direct_sentinel_and_empty_values_are_direct() -> None:
    for value in (None, "", "  ", DIRECT, "none", "off"):
        assert is_direct(value) is True
        assert normalized(value) == DIRECT
        assert cli_args(value) == ["--no-proxy"]


def test_proxy_url_is_preserved() -> None:
    value = "  http://127.0.0.1:17897 "
    assert is_direct(value) is False
    assert normalized(value) == "http://127.0.0.1:17897"
    assert cli_args(value) == ["--proxy", "http://127.0.0.1:17897"]
