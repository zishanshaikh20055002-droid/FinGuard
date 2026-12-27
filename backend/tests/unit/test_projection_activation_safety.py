"""Projection activation must fail closed without a writer fence."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.core.errors import DomainError
from app.features import routes


def test_activation_refuses_before_read_or_write(monkeypatch):
    store = Mock()
    get_store = Mock(return_value=store)
    monkeypatch.setattr(routes, "_require_store", get_store)
    with pytest.raises(DomainError) as error:
        routes.activate_projection("candidate", SimpleNamespace(role="admin"), object(), object())
    assert error.value.code == "projection_activation_unavailable"
    assert error.value.status_code == 409
    get_store.assert_not_called()
    store.activate.assert_not_called()


def test_activation_retains_admin_authorization():
    with pytest.raises(DomainError) as error:
        routes.activate_projection("candidate", SimpleNamespace(role="analyst"), object(), object())
    assert error.value.code == "forbidden"
    assert error.value.status_code == 403
