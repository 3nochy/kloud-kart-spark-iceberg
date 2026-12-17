"""Prove that every raw row is accounted for before anything is published."""

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# An order is recorded within a minute of its purchase event. Anything slower
# means a clock has gone wrong again (F-01).
MOST_SECONDS_FROM_PURCHASE = 120


class ReconciliationError(Exception):
    """The curated rows do not add up to the raw rows."""


@dataclass(frozen=True)
class Check:
    name: str
    expected: int
    actual: int

    @property
    def holds(self) -> bool:
        return self.expected == self.actual

    def __str__(self) -> str:
        outcome = "ok" if self.holds else "DOES NOT MATCH"
        return f"{self.name}: expected {self.expected:,}, found {self.actual:,}, {outcome}"


def count_extra_copies(raw: DataFrame, key: list[str]) -> int:
    """Count repeated rows in the raw data itself, separately from the cleaning code."""
    copies = raw.groupBy(F.xxhash64(*key).alias("key")).count()
    return copies.agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()[0]


def count_orders_far_from_purchase(events: DataFrame, order_lines: DataFrame) -> int:
    """Count orders with no purchase event, or one at a different time."""
    purchases = (events.filter("event_type = 'purchase'").groupBy("order_id")
                 .agg(F.min("event_ts").alias("purchase_ts")))
    orders = order_lines.groupBy("order_id").agg(F.min("order_ts").alias("order_ts"))
    seconds = F.expr("abs(timestampdiff(SECOND, purchase_ts, order_ts))")
    return (orders.join(purchases, "order_id", "left")
            .filter(F.coalesce(seconds > MOST_SECONDS_FROM_PURCHASE, F.lit(True))).count())


def require_all(checks: list[Check]) -> None:
    failed = [f"  - {check}" for check in checks if not check.holds]
    if failed:
        raise ReconciliationError(
            "Row counts do not reconcile, nothing was published\n" + "\n".join(failed))
