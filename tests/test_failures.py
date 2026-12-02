"""Capacity classification keeps upstream overload away from node repair."""

import pytest

from nim_openai.failures import (
    classify_failure,
    is_capacity_failure,
    is_external_failure,
)

WRAPPER_529 = (
    '{"error":{"message":"upstream HTTP 529: Unknown status code [529]",'
    '"type":"server_error","code":"upstream_capacity"}}'
)
WRAPPER_POOL = (
    '{"error":{"message":"upstream HTTP 500: Pool#acquire(Duration) has been '
    'pending for more than the configured timeout of 45000ms",'
    '"type":"server_error","code":"upstream_capacity"}}'
)


@pytest.mark.parametrize("body", [WRAPPER_529, WRAPPER_POOL])
def test_wrapper_capacity_errors_are_not_node_failures(body) -> None:
    failure = classify_failure(503, body, stage="request")
    assert failure.category == "capacity"
    assert failure.signature == "capacity"
    # Rebuilding a browser tab cannot fix an overloaded upstream model.
    assert is_external_failure(failure) is True


def test_unrelated_503_is_still_a_node_failure() -> None:
    failure = classify_failure(503, '{"error":{"message":"wrapper crashed"}}')
    assert failure.category == "upstream_5xx"


def test_capacity_requires_a_body_marker() -> None:
    # The wrapper maps every capacity failure to 503, so the status alone is
    # not enough evidence to spare a node from repair.
    assert is_capacity_failure(503, "upstream http 503") is False
    assert is_capacity_failure(503, "code\":\"upstream_capacity") is True
    assert is_capacity_failure(200, "upstream_capacity") is False


def test_validation_capacity_is_classified_like_request_capacity() -> None:
    failure = classify_failure(529, "Unknown status code [529]", stage="validation")
    assert failure.category == "capacity"
