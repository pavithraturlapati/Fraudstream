"""Python reference implementation of the Flink feature window.

Mirrors flink/sql/features.sql:
    OVER (PARTITION BY user_id ORDER BY event_time
          RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW)
i.e. for each transaction, aggregate the same user's transactions whose event time
is within the preceding 300 seconds (inclusive), including the current one.

Used by the offline ablation and checked against the real Flink job by
experiments/flink_parity.py.
"""
from collections import defaultdict, deque

WINDOW_S = 300
RISKY_CATEGORIES = {"online", "electronics", "travel"}


class UserWindows:
    """Per-user rolling window; call add() in event-time order per user."""

    def __init__(self, window_s: float = WINDOW_S):
        self.window_s = window_s
        self._history = defaultdict(deque)   # user_id -> (t, amount, category)

    def add(self, user_id: int, t: float, amount: float, category: str, event_time: str) -> dict:
        h = self._history[user_id]
        h.append((t, amount, category))
        while h and h[0][0] < t - self.window_s:
            h.popleft()
        amounts = [a for _, a, _ in h]
        return {
            "user_id": user_id,
            "event_time": event_time,
            "txn_count_5m": len(h),
            "amount_sum_5m": sum(amounts),
            "amount_avg_5m": sum(amounts) / len(amounts),
            "amount_max_5m": max(amounts),
            "risky_category_count_5m": sum(c in RISKY_CATEGORIES for *_, c in h),
        }
