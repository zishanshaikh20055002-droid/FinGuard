"""Success acknowledgement follows transaction commit, including failed commits."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from backend.scripts import create_admin


@pytest.mark.parametrize("commit_fails", [False, True])
def test_create_admin_acknowledges_only_after_commit(monkeypatch, capsys, commit_fails):
    session = MagicMock()
    session.scalar.return_value = None
    transaction = MagicMock()
    if commit_fails:
        transaction.__exit__.side_effect = RuntimeError("commit failed")
    session.begin.return_value = transaction
    context = MagicMock()
    context.__enter__.return_value = session
    monkeypatch.setattr(create_admin, "Session", lambda engine: context)
    monkeypatch.setattr(create_admin, "get_engine", lambda url: object())
    monkeypatch.setattr(create_admin, "get_settings", lambda: SimpleNamespace(database_url="test"))
    monkeypatch.setattr(create_admin.getpass, "getpass", lambda prompt: "Testing Password 123!")
    monkeypatch.setattr(create_admin, "hash_password", lambda password, settings: "hash")
    monkeypatch.setattr(create_admin, "audit", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "sys.argv", ["create_admin", "--email", "admin@example.com", "--confirm-admin"]
    )
    if commit_fails:
        with pytest.raises(RuntimeError, match="commit failed"):
            create_admin.main()
        assert "Administrator created." not in capsys.readouterr().out
    else:
        create_admin.main()
        assert "Administrator created." in capsys.readouterr().out
    transaction.__exit__.assert_called_once()


def test_rotate_admin_commit_failure_has_no_success(monkeypatch, capsys):
    from uuid import uuid4

    session = MagicMock()
    session.scalar.return_value = SimpleNamespace(role="admin", id=uuid4())
    transaction = MagicMock()
    transaction.__exit__.side_effect = RuntimeError("commit failed")
    session.begin.return_value = transaction
    context = MagicMock()
    context.__enter__.return_value = session
    monkeypatch.setattr(create_admin, "Session", lambda engine: context)
    monkeypatch.setattr(create_admin, "get_engine", lambda url: object())
    monkeypatch.setattr(create_admin, "get_settings", lambda: SimpleNamespace(database_url="test"))
    monkeypatch.setattr(create_admin.getpass, "getpass", lambda prompt: "Testing Password 123!")
    monkeypatch.setattr(create_admin, "hash_password", lambda password, settings: "hash")
    monkeypatch.setattr(create_admin, "audit", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "sys.argv",
        [
            "create_admin",
            "--email",
            "admin@example.com",
            "--confirm-admin",
            "--rotate-existing-password",
        ],
    )
    with pytest.raises(RuntimeError, match="commit failed"):
        create_admin.main()
    assert "Administrator password rotated." not in capsys.readouterr().out
