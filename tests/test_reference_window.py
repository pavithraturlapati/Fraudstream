import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "experiments"))
from reference_window import UserWindows  # noqa: E402


def test_window_includes_current_row_and_boundary():
    w = UserWindows(window_s=300)
    w.add(1, 0.0, 100.0, "grocery", "t0")
    row = w.add(1, 300.0, 50.0, "online", "t1")      # exactly 300 s later: still inside
    assert row["txn_count_5m"] == 2
    assert row["amount_sum_5m"] == pytest.approx(150.0)
    assert row["amount_avg_5m"] == pytest.approx(75.0)
    assert row["amount_max_5m"] == pytest.approx(100.0)
    assert row["risky_category_count_5m"] == 1


def test_rows_older_than_window_expire():
    w = UserWindows(window_s=300)
    w.add(1, 0.0, 900.0, "electronics", "t0")
    row = w.add(1, 300.001, 10.0, "fuel", "t1")
    assert row["txn_count_5m"] == 1
    assert row["amount_max_5m"] == pytest.approx(10.0)
    assert row["risky_category_count_5m"] == 0


def test_users_are_independent():
    w = UserWindows()
    w.add(1, 0.0, 500.0, "travel", "a")
    row = w.add(2, 1.0, 20.0, "grocery", "b")
    assert row["txn_count_5m"] == 1
    assert row["user_id"] == 2
