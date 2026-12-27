"""Scope and retained-target guards for the isolated schema-copy helper."""

from unittest.mock import MagicMock

import pytest
from sqlalchemy.engine import make_url

from app.native_intelligence import restore_04p_close as restore

SOURCE = "finguard_04p_close_reference_0123456789"
TARGET = "finguard_04p_close_restore_0123456789"
URL = (
    "postgresql+psycopg://fg_test_owner@127.0.0.1:55461/finguard_test"
    "?options=-csearch_path%3D" + SOURCE
)


def engine():
    subject = MagicMock()
    subject.url = make_url(URL)
    connection = subject.begin.return_value.__enter__.return_value
    return subject, connection


def test_invalid_or_identical_schema_rejected_before_connection():
    subject, _ = engine()
    with pytest.raises(ValueError):
        restore.clone_functioning_schema(subject, SOURCE, "public")
    with pytest.raises(ValueError):
        restore.clone_functioning_schema(subject, SOURCE, SOURCE)
    subject.begin.assert_not_called()


def test_wrong_owner_rejected_before_copy(monkeypatch):
    subject, connection = engine()
    monkeypatch.setattr(restore, "verify_test_connection", lambda _: None)
    connection.scalar.side_effect = [SOURCE, False, "fg_test_owner", "010b04pc03", "other_owner"]
    with pytest.raises(ValueError, match="owner mismatch"):
        restore.clone_functioning_schema(subject, SOURCE, TARGET)
    assert not any(
        "INSERT" in str(call).upper() or "UPDATE" in str(call).upper()
        for call in connection.execute.call_args_list
    )


def test_non_pristine_target_rejected_before_copy(monkeypatch):
    subject, connection = engine()
    monkeypatch.setattr(restore, "verify_test_connection", lambda _: None)

    def reject(*_):
        raise RuntimeError("retained evidence")

    monkeypatch.setattr(restore, "verify_pristine_schema", reject)
    connection.scalar.side_effect = [
        SOURCE,
        False,
        "fg_test_owner",
        "010b04pc03",
        "fg_test_owner",
        "010b04pc03",
    ]
    with pytest.raises(RuntimeError, match="retained evidence"):
        restore.clone_functioning_schema(subject, SOURCE, TARGET)
    assert not any(
        "INSERT" in str(call).upper() or "UPDATE" in str(call).upper()
        for call in connection.execute.call_args_list
    )
