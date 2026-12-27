"""Atomic, non-destructive bounded archive copy for native intelligence audit rows."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_URL, UUID, uuid5

from fastapi.encoders import jsonable_encoder
from sqlalchemy import select, text

from app.models import JournalEntry, OutboxEvent, Transaction
from app.native_intelligence.models import (
    NativeArchivedReceipt,
    NativeArchiveManifest,
    NativeArchiveRecord,
    NativeInvestigation,
    NativeInvestigationFeedback,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeStreamCursor,
)


def payload(row) -> dict:
    return jsonable_encoder(
        {column.key: getattr(row, column.key) for column in row.__table__.columns}
    )


def canonical(records: list[dict]) -> str:
    return hashlib.sha256(
        json.dumps(records, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def copy_cohort(
    session_factory,
    event_ids: list[UUID],
    cutoff_at: datetime,
    *,
    engineering_fixture: bool = False,
    fault: str | None = None,
) -> dict:
    if not 1 <= len(event_ids) <= 100 or len(set(event_ids)) != len(event_ids):
        raise ValueError("cohort requires 1..100 unique event IDs")
    if cutoff_at.tzinfo is None:
        raise ValueError("cutoff must be timezone aware")
    if not engineering_fixture and cutoff_at > datetime.now(UTC) - timedelta(days=30):
        raise ValueError("archive candidate must be outside active 30-day window")
    ordered_ids = sorted(event_ids, key=str)
    manifest_id = uuid5(NAMESPACE_URL, "010B-04P:" + ",".join(map(str, ordered_ids)))
    with session_factory() as session, session.begin():
        session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        if engineering_fixture and (
            session.scalar(text("select current_database()")) != "finguard_test"
            or not (session.scalar(text("select current_schema()")) or "").startswith(
                ("finguard_04p_test_", "finguard_04p_close_")
            )
        ):
            raise ValueError("fixture archive requires isolated schema")
        records: list[dict] = []
        receipts: list[NativeProcessedEvent] = []
        for event_id in ordered_ids:
            receipt = session.get(NativeProcessedEvent, event_id)
            if receipt is None or receipt.occurred_at > cutoff_at:
                raise ValueError("missing receipt or event newer than cutoff")
            receipts.append(receipt)
            records.append(
                {"event_id": str(event_id), "kind": "receipt", "payload": payload(receipt)}
            )
            for kind, cls in (
                ("observation", NativeRiskObservation),
                ("quarantine", NativeQuarantine),
            ):
                for row in session.scalars(select(cls).where(cls.event_id == event_id)):
                    records.append(
                        {"event_id": str(event_id), "kind": kind, "payload": payload(row)}
                    )
            for investigation in session.scalars(
                select(NativeInvestigation).where(
                    NativeInvestigation.transaction_id == receipt.transaction_id
                )
            ):
                records.append(
                    {
                        "event_id": str(event_id),
                        "kind": "investigation",
                        "payload": payload(investigation),
                    }
                )
                for feedback in session.scalars(
                    select(NativeInvestigationFeedback).where(
                        NativeInvestigationFeedback.investigation_id == investigation.id
                    )
                ):
                    records.append(
                        {
                            "event_id": str(event_id),
                            "kind": "feedback",
                            "payload": payload(feedback),
                        }
                    )
        records.sort(key=lambda row: (row["event_id"], row["kind"], row["payload"].get("id", "")))
        digest = canonical(records)
        counts = {
            kind: sum(row["kind"] == kind for row in records)
            for kind in ("receipt", "observation", "quarantine", "investigation", "feedback")
        }
        existing = session.get(NativeArchiveManifest, manifest_id)
        if existing is not None:
            if (
                existing.sha256 != digest
                or existing.counts != counts
                or existing.cutoff_at != cutoff_at
                or existing.event_ids != [str(i) for i in ordered_ids]
            ):
                raise ValueError("archive retry differs from committed manifest")
            return {
                "status": "already_committed",
                "manifest_id": str(manifest_id),
                "sha256": digest,
                "counts": counts,
            }
        for receipt in receipts:
            session.add(
                NativeArchivedReceipt(
                    event_id=receipt.event_id,
                    transaction_id=receipt.transaction_id,
                    fingerprint=receipt.fingerprint,
                    status=receipt.status,
                    occurred_at=receipt.occurred_at,
                    payload=payload(receipt),
                )
            )
        for row in records:
            if row["kind"] == "receipt":
                continue
            session.add(
                NativeArchiveRecord(
                    event_id=UUID(row["event_id"]),
                    kind=row["kind"],
                    record_id=UUID(row["payload"]["id"]),
                    payload=row["payload"],
                )
            )
        session.add(
            NativeArchiveManifest(
                id=manifest_id,
                cutoff_at=cutoff_at,
                event_ids=[str(i) for i in ordered_ids],
                counts=counts,
                sha256=digest,
            )
        )
        if fault == "before_commit":
            raise RuntimeError("injected before archive commit")
    if fault == "after_commit":
        raise RuntimeError("injected after archive commit before acknowledgement")
    return {
        "status": "committed",
        "manifest_id": str(manifest_id),
        "sha256": digest,
        "counts": counts,
    }


def verify_archive(session_factory, manifest_id: UUID) -> dict:
    with session_factory() as session:
        manifest = session.get(NativeArchiveManifest, manifest_id)
        if manifest is None:
            raise ValueError("archive manifest missing")
        ids = manifest.event_ids
        if (
            not isinstance(ids, list)
            or not 1 <= len(ids) <= 100
            or not all(isinstance(i, str) for i in ids)
            or sorted(set(ids)) != ids
            or uuid5(NAMESPACE_URL, "010B-04P:" + ",".join(ids)) != manifest_id
        ):
            raise ValueError("archive identity mismatch")
        rows = []
        for id_text in manifest.event_ids:
            event_id = UUID(id_text)
            receipt = session.get(NativeArchivedReceipt, event_id)
            if receipt is None:
                raise ValueError("archived receipt missing")
            for key in ("event_id", "transaction_id", "fingerprint", "status", "occurred_at"):
                if jsonable_encoder(getattr(receipt, key)) != receipt.payload.get(key):
                    raise ValueError("archive receipt identity mismatch")
            rows.append({"event_id": id_text, "kind": "receipt", "payload": receipt.payload})
            for item in session.scalars(
                select(NativeArchiveRecord).where(NativeArchiveRecord.event_id == event_id)
            ):
                if item.payload.get("id") != str(item.record_id):
                    raise ValueError("archive record identity mismatch")
                rows.append({"event_id": id_text, "kind": item.kind, "payload": item.payload})
        rows.sort(key=lambda row: (row["event_id"], row["kind"], row["payload"].get("id", "")))
        digest = canonical(rows)
        if digest != manifest.sha256:
            raise ValueError("archive hash mismatch")
        counts = {
            kind: sum(row["kind"] == kind for row in rows)
            for kind in ("receipt", "observation", "quarantine", "investigation", "feedback")
        }
        if counts != manifest.counts:
            raise ValueError("archive count mismatch")
        return {"manifest_id": str(manifest.id), "sha256": digest, "counts": counts}


def restore_cohort(source_factory, target_factory, manifest_id: UUID) -> dict:
    """Restore archive tables only into a fresh migrated schema; no active-state replay."""
    verified = verify_archive(source_factory, manifest_id)
    with source_factory() as source:
        manifest = source.get(NativeArchiveManifest, manifest_id)
        event_ids = [UUID(value) for value in manifest.event_ids]
        receipts = [source.get(NativeArchivedReceipt, event_id) for event_id in event_ids]
        records = source.scalars(
            select(NativeArchiveRecord).where(NativeArchiveRecord.event_id.in_(event_ids))
        ).all()
        with target_factory() as target, target.begin():
            if target.scalar(text("select current_database()")) != "finguard_test" or not (
                target.scalar(text("select current_schema()")) or ""
            ).startswith(("finguard_04p_restore_", "finguard_04p_close_restore_")):
                raise ValueError("isolated restore target required")
            existing = target.get(NativeArchiveManifest, manifest_id)
            if existing is not None:
                if existing.sha256 != verified["sha256"]:
                    raise ValueError("restored manifest differs")
            else:
                for receipt in receipts:
                    target.add(
                        NativeArchivedReceipt(
                            event_id=receipt.event_id,
                            transaction_id=receipt.transaction_id,
                            fingerprint=receipt.fingerprint,
                            status=receipt.status,
                            occurred_at=receipt.occurred_at,
                            payload=receipt.payload,
                        )
                    )
                for record in records:
                    target.add(
                        NativeArchiveRecord(
                            event_id=record.event_id,
                            kind=record.kind,
                            record_id=record.record_id,
                            payload=record.payload,
                        )
                    )
                target.add(
                    NativeArchiveManifest(
                        id=manifest.id,
                        cutoff_at=manifest.cutoff_at,
                        event_ids=manifest.event_ids,
                        counts=manifest.counts,
                        sha256=manifest.sha256,
                    )
                )
    result = verify_archive(target_factory, manifest_id)
    if result != verified:
        raise ValueError("restored archive differs")
    return result


def stage_receipt_cleanup(
    session_factory,
    manifest_id: UUID,
    *,
    allowed_schemas: set[str],
    fault: str | None = None,
) -> dict:
    """Remove copied active receipts only in an explicitly allowlisted disposable schema.

    Financial records, outbox, observations, revisions, quarantine and feedback
    remain untouched. This is an engineering gate, not an operational scheduler.
    """
    with session_factory() as session:
        schema = session.scalar(text("SELECT current_schema()"))
        database = session.scalar(text("SELECT current_database()"))
    if (
        database != "finguard_test"
        or schema not in allowed_schemas
        or not schema.startswith("finguard_04p_close_restore_")
    ):
        raise ValueError("cleanup requires exact disposable-schema allowlist")
    verified = verify_archive(session_factory, manifest_id)
    with session_factory() as session, session.begin():
        if (
            session.scalar(text("select current_schema()")) != schema
            or session.scalar(text("select current_database()")) != "finguard_test"
        ):
            raise ValueError("cleanup target changed")
        cursor = session.scalar(
            select(NativeStreamCursor)
            .where(NativeStreamCursor.id == 1)
            .with_for_update(nowait=True)
        )
        if cursor is None:
            raise ValueError("account-state cursor missing")
        manifest = session.get(NativeArchiveManifest, manifest_id)
        if manifest is None or manifest.sha256 != verified["sha256"]:
            raise ValueError("archive manifest changed")
        removed = []
        for id_text in manifest.event_ids:
            event_id = UUID(id_text)
            archived = session.get(NativeArchivedReceipt, event_id)
            outbox = session.get(OutboxEvent, event_id)
            if archived is None or outbox is None:
                raise ValueError("archive or committed outbox source missing")
            transaction = session.get(Transaction, archived.transaction_id)
            journal = session.scalar(
                select(JournalEntry).where(
                    JournalEntry.transaction_id == archived.transaction_id,
                    JournalEntry.entry_type == "standard",
                    JournalEntry.status == "posted",
                )
            )
            if transaction is None or journal is None:
                raise ValueError("financial replay dependency missing")
            active = session.get(NativeProcessedEvent, event_id)
            if active is None:
                continue
            if payload(active) != archived.payload:
                raise ValueError("archived receipt differs from active authority")
            if (
                session.scalar(
                    select(NativeRiskObservation.id)
                    .where(NativeRiskObservation.event_id == event_id)
                    .limit(1)
                )
                is None
            ):
                raise ValueError("original observation missing")
            session.delete(active)
            removed.append(id_text)
        if fault == "before_commit":
            raise RuntimeError("injected during staged cleanup before commit")
    if fault == "after_commit":
        raise RuntimeError("injected after staged cleanup commit")
    return {
        "schema": schema,
        "manifest_id": str(manifest_id),
        "removed_active_receipt_ids": removed,
        "archive_sha256": verified["sha256"],
    }
