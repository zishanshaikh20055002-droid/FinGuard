"""Safety checks that reject an unsafe archival cohort before database access."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.native_intelligence.archive_04p import copy_cohort


def test_archive_rejects_recent_cutoff_without_fixture_override():
    with pytest.raises(ValueError, match="outside active 30-day window"):
        copy_cohort(lambda: None, [uuid4()], datetime.now(UTC))


def test_archive_rejects_duplicate_event_ids_and_naive_cutoff():
    event_id = uuid4()
    with pytest.raises(ValueError, match="unique event IDs"):
        copy_cohort(lambda: None, [event_id, event_id], datetime.now(UTC))
    with pytest.raises(ValueError, match="timezone aware"):
        copy_cohort(lambda: None, [event_id], datetime.now())
