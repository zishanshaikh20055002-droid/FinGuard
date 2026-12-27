from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.features.redis_store import HistoricalReadLimitExceeded
from app.features.service import FeatureUnavailable, get_account_features


def test_online_limit_failure_never_writes_features():
    class Store:
        def active_version(self):
            return "v1"

        def bounded_historical_events(self, *args):
            raise HistoricalReadLimitExceeded("bounded")

        def store_features(self, *args):
            pytest.fail("partial features were persisted")

    with pytest.raises(FeatureUnavailable, match="exceeds supported limit"):
        get_account_features(Store(), uuid4(), "USD", datetime.now(UTC), SimpleNamespace())
