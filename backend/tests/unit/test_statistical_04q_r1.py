import pytest

from app.native_intelligence.statistical_04q_r1 import locations, sequential_statistics


def test_negative_transfer_gate_and_sparse_support():
    assert locations([], [5.0] * 30)["gated"] is None
    assert locations([5.0, 5.1, 4.9], [5.0] * 30)["fixed"] == pytest.approx(5.0)
    mismatch = locations([5.0, 5.1, 4.9], [6.0] * 30)
    assert mismatch["gated"] == pytest.approx(5.0)
    assert mismatch["fixed"] > 5.5
    assert locations([5.0], [6.0] * 4)["fixed"] == 5.0


def test_sequential_minimum_support_and_finite_input():
    with pytest.raises(ValueError, match="twenty"):
        sequential_statistics([5.0] * 19)
    with pytest.raises(ValueError, match="finite"):
        sequential_statistics([5.0] * 19 + [float("nan")])
    values = sequential_statistics([5.0] * 20 + [6.0] * 5)
    assert values["median_difference"] == pytest.approx(1.0)
    assert values["EWMA"] > 0
    assert values["CUSUM"] > 0
