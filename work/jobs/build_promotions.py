"""Build the promotion table: every promotion against comparable ordinary days.

    spark-submit build_promotions.py

Reads only the curated tables, so run it after a rebuild or a one-month reprocess.
"""

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import promotions
from kloudkart.contract import ContractError
from kloudkart.reconcile import Check
from kloudkart.runs import namespace_argument, record_checks, recorded_run, run_command
from kloudkart.tables import (EVENTS, ORDER_LINES, PROMOTION_PERFORMANCE, PROMOTIONS, Lake,
                              replace_all)


def revenue_straight_from_orders(order_lines: DataFrame, calendar: DataFrame) -> int:
    """Promotion revenue in pesewas, by a simple join that skips the hour matching."""
    inside = F.expr("order_ts >= starts_at_local AND order_ts < ends_at_local"
                    " AND (promo_category = 'ALL' OR promo_category = category)")
    renamed = calendar.withColumnRenamed("category", "promo_category").drop("promo_code")
    sold = order_lines.filter("status <> 'cancelled'")
    return pesewas(sold.join(F.broadcast(renamed), inside))


def pesewas(frame: DataFrame) -> int:
    return int(frame.agg(F.coalesce(F.sum("revenue_ghs"), F.lit(0)) * 100).first()[0])


def build(lake: Lake, run_id: str) -> None:
    calendar, order_lines = lake.read(PROMOTIONS), lake.read(ORDER_LINES)
    windows = (promotions.promotion_windows(calendar)
               .unionByName(promotions.ordinary_windows(calendar))).cache()
    measured = promotions.measure_windows(lake.read(EVENTS), order_lines, windows)
    performance = promotions.compare_with_ordinary_days(measured, calendar).cache()
    without_days = performance.filter("comparison_days IS NULL").count()
    record_checks(lake, run_id, [
        Check("one row per promotion", calendar.count(), performance.count()),
        Check("promotion revenue in pesewas",
              revenue_straight_from_orders(order_lines, calendar), pesewas(performance)),
        Check("promotions without a comparable day", 0, without_days),
    ])
    replace_all(performance, lake.name(PROMOTION_PERFORMANCE))


def run(spark: SparkSession, namespace: str) -> None:
    lake = Lake(spark, namespace)
    if not lake.is_built():
        raise ContractError(f"Namespace {namespace}", ["run rebuild_history.py first"])
    lake.create_tables()
    with recorded_run(lake, "promotions", namespace) as run_id:
        build(lake, run_id)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--namespace", default="curated", type=namespace_argument,
                        help="where the tables are")
    namespace = parser.parse_args().namespace
    return run_command("build_promotions", lambda spark: run(spark, namespace))


if __name__ == "__main__":
    sys.exit(main())
