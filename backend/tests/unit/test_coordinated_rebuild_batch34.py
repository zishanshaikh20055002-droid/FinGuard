import pytest

from app.features.historical import rebuild_projection


def test_coordinated_rebuild_refuses_before_session_or_store_access():
    def fail():
        pytest.fail("session factory must not be called")

    class Store:
        def __getattr__(self, name):
            pytest.fail(f"store accessed: {name}")

    with pytest.raises(RuntimeError, match="projection_rebuild_unavailable"):
        rebuild_projection(fail, Store(), "candidate", coordinated=True)
