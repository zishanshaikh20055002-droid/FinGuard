"""Fixed projection mode refuses unqualified coordinated consumer."""

from unittest.mock import Mock

import pytest

from app.features.consumer import FeatureProjectionConsumer


@pytest.mark.parametrize("failure", [None, "redis", "inbox"])
def test_actual_consumer_coordinated_path(failure):
    store = Mock()
    with pytest.raises(RuntimeError, match="coordinated_projection_unavailable"):
        FeatureProjectionConsumer(store, coordinated=True)
    store.assert_not_called()
    store.apply_event.assert_not_called()
    store.apply_event_fenced.assert_not_called()
