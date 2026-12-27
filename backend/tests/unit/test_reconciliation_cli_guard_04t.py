"""Privileged local recovery must reject non-local and non-disposable targets."""

import pytest

from app.native_intelligence.reconciliation_04s_r2 import require_local_test_url


def test_disposable_loopback_target_is_accepted() -> None:
    require_local_test_url(
        "postgresql+psycopg://fixture@127.0.0.1:5432/finguard_test"
        "?options=-csearch_path%3Dfinguard_04s_final_test"
    )


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://fixture@remote.example/finguard_test"
        "?options=-csearch_path%3Dfinguard_04s_final_test",
        "postgresql+psycopg://fixture@127.0.0.1/production_finguard_test"
        "?options=-csearch_path%3Dfinguard_04s_final_test",
        "postgresql+psycopg://fixture@127.0.0.1/finguard_test?options=-csearch_path%3Dpublic",
        "postgresql+psycopg://fixture@127.0.0.1/finguard_test"
        "?options=-csearch_path%3Dfinguard_04s_final_test%3Bsearch_path%3Dpublic",
    ],
)
def test_non_disposable_target_is_rejected(url: str) -> None:
    with pytest.raises(RuntimeError, match="isolated local test schema required"):
        require_local_test_url(url)


def test_isolated_port_requires_exact_user_and_loopback():
    query = "?options=-csearch_path%3Dfinguard_04s_close_test_0123456789"
    require_local_test_url(
        "postgresql+psycopg://fg_test_owner@127.0.0.1:55461/finguard_test" + query
    )
    for prefix in (
        "postgresql+psycopg://postgres@127.0.0.1:55461/finguard_test",
        "postgresql+psycopg://fg_test_owner@localhost:55461/finguard_test",
    ):
        with pytest.raises(RuntimeError, match="isolated local test schema required"):
            require_local_test_url(prefix + query)
