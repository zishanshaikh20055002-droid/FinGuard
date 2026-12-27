"""Exact test-schema database copy for bounded 04P-CLOSE recovery qualification.

This is intentionally restricted to fresh disposable schemas in finguard_test.
It copies rows into already migrated tables, preserving their real constraints
and indexes. It is not an operational backup or cross-host restore utility.
"""

from __future__ import annotations

import hashlib
import re

from sqlalchemy import text

import app.models  # noqa: F401
import app.native_intelligence.models  # noqa: F401
from app.db.base import Base
from app.native_intelligence.disposable_guard import (
    validate_test_url,
    verify_pristine_schema,
    verify_test_connection,
)


def _schema(value: str) -> str:
    if not re.fullmatch(r"finguard_04p_close_(reference|restore)_[a-f0-9]{8,32}", value):
        raise ValueError("exact disposable 04P-CLOSE schema required")
    return value


def _fingerprint(connection, schema: str, table: str) -> tuple[int, str]:
    rows = (
        connection.execute(text(f'SELECT to_jsonb(t)::text FROM "{schema}"."{table}" t ORDER BY 1'))
        .scalars()
        .all()
    )
    return len(rows), hashlib.sha256("\n".join(rows).encode()).hexdigest()


def clone_functioning_schema(engine, source: str, target: str) -> dict:
    source, target = _schema(source), _schema(target)
    if source == target or not source.startswith("finguard_04p_close_reference_"):
        raise ValueError("source must be a distinct reference schema")
    if not target.startswith("finguard_04p_close_restore_"):
        raise ValueError("target must be a restore schema")
    url = engine.url
    validate_test_url(url.set(query={}).render_as_string(hide_password=False), require_schema=False)
    if dict(url.query) != {"options": f"-csearch_path={source}"}:
        raise ValueError("reference connection must select the verified source schema")
    receipts = {}
    with engine.begin() as connection:
        verify_test_connection(connection)
        if connection.scalar(text("SELECT current_schema()")) != source:
            raise ValueError("reference connection schema mismatch")
        if (
            connection.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname=current_user"))
            is not False
        ):
            raise ValueError("test role must not be superuser")
        for schema in (source, target):
            owner = connection.scalar(
                text("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname=:name"),
                {"name": schema},
            )
            if owner != "fg_test_owner":
                raise ValueError("disposable schema owner mismatch")
            version = connection.scalar(text(f'SELECT version_num FROM "{schema}".alembic_version'))
            if version != "010b04pc03":
                raise ValueError("both schemas must be migrated to the supported head")
        # Existing financial trigger functions use unqualified journal names.
        # Resolve those names inside the restored schema throughout this copy.
        connection.execute(text(f'SET LOCAL search_path TO "{target}"'))
        connection.execute(text("SET LOCAL lock_timeout = '1000ms'"))
        tables = ", ".join(f'"{target}"."{table.name}"' for table in Base.metadata.sorted_tables)
        connection.execute(text(f"LOCK TABLE {tables} IN ACCESS EXCLUSIVE MODE"))
        verify_pristine_schema(connection, target)
        for table in Base.metadata.sorted_tables:
            name = table.name
            columns = [column.name for column in table.columns]
            quoted = ", ".join(f'"{column}"' for column in columns)
            source_count, source_hash = _fingerprint(connection, source, name)
            target_count, _ = _fingerprint(connection, target, name)
            if name in (
                "native_intelligence_state",
                "native_intelligence_cursor_v2",
                "native_outbox_scan_checkpoint",
                "feature_projection_control",
            ):
                if source_count != target_count or source_count != 1:
                    raise ValueError("seeded state shape differs")
                assignments = ", ".join(
                    f'"{column}" = s."{column}"' for column in columns if column != "id"
                )
                connection.execute(
                    text(
                        f'UPDATE "{target}"."{name}" t SET {assignments} '
                        f'FROM "{source}"."{name}" s WHERE t.id = s.id'
                    )
                )
            elif target_count:
                raise ValueError(f"target table {name} is not empty")
            elif source_count:
                selected = quoted
                if name == "journal_entries":
                    selected = ", ".join(
                        "CASE WHEN status = 'posted' THEN 'draft' ELSE status END"
                        if column == "status"
                        else "CASE WHEN status = 'posted' THEN NULL ELSE posted_at END"
                        if column == "posted_at"
                        else f'"{column}"'
                        for column in columns
                    )
                connection.execute(
                    text(
                        f'INSERT INTO "{target}"."{name}" ({quoted}) '
                        f'SELECT {selected} FROM "{source}"."{name}"'
                    )
                )
            if name == "journal_entries":
                # Lines must be inserted while their parent is draft. The
                # unchanged posting triggers validate them when posted below.
                continue
            if name == "journal_lines":
                connection.execute(
                    text(
                        f'UPDATE "{target}".journal_entries t SET status = s.status, '
                        f'posted_at = s.posted_at FROM "{source}".journal_entries s '
                        "WHERE t.id = s.id AND s.status = 'posted'"
                    )
                )
                expected = _fingerprint(connection, source, "journal_entries")
                actual = _fingerprint(connection, target, "journal_entries")
                if expected != actual:
                    raise AssertionError("restored journal header differs")
                receipts["journal_entries"] = {"rows": actual[0], "sha256": actual[1]}
            actual_count, actual_hash = _fingerprint(connection, target, name)
            if (actual_count, actual_hash) != (source_count, source_hash):
                raise AssertionError(f"restored table {name} differs")
            receipts[name] = {"rows": actual_count, "sha256": actual_hash}
    return receipts
