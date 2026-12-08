"""Commit-1 smoke tests for pos-ledger."""

import pytest

from pos_ledger.core import health_check


def test_health_check_valid_name_returns_ok() -> None:
    # Arrange
    service_name = "  api-gateway  "

    # Act
    result = health_check(service_name)

    # Assert
    assert result == "api-gateway: ok"


def test_health_check_blank_name_raises_value_error() -> None:
    # Arrange
    service_name = "   "

    # Act & Assert
    with pytest.raises(ValueError, match="must not be blank"):
        health_check(service_name)
