"""Deny execution of unqualified historical database utilities."""


def reject_legacy_database_execution() -> None:
    """Fail before historical utilities can open a connection or mutate state."""
    raise RuntimeError("Historical database utility disabled: no approved execution path")
