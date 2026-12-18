"""Rebuild one month of the curated history and leave every other month alone.

    spark-submit reprocess_month.py --data /home/jovyan/data/history --month 2026-03

Uses the same cleaning rules and checks as the full rebuild. It does not touch
the audit tags or rejected_rows, which describe the last full rebuild.
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import cleaning, contract, sources
from kloudkart.contract import ContractError
from kloudkart.corrections import count_applied, merge_corrections
from kloudkart.months import Month
from kloudkart.reconcile import Check, count_extra_copies, count_orders_far_from_purchase
from kloudkart.runs import logger, namespace_argument, record_checks, recorded_run, run_command
from kloudkart.tables import EVENTS, ORDER_LINES, Lake, replace_events

# An order and its purchase event can fall either side of midnight on the 1st.
MONTH_EDGE_MINUTES = 5


def read_raw_events(spark: SparkSession, data: Path, month: Month) -> tuple[DataFrame, DataFrame]:
    """Read the month's events from each platform, including those that arrived late."""
    in_month = month.covers("event_ts")
    old = (sources.read_old_platform_events(spark, data)
           .filter(month.old_platform_folders()).filter(in_month))
    new = (sources.read_new_platform_events(spark, data)
           .filter(month.new_platform_folders()).filter(in_month))
    return old, new


def read_raw_orders(spark: SparkSession, data: Path, month: Month) -> DataFrame:
    """Read the month's order lines from every export, judged by their corrected time."""
    orders = sources.read_orders(spark, data)
    in_month = cleaning.correct_app_clock(orders).filter(month.covers("order_ts"))
    return (in_month.drop("order_ts").withColumnRenamed("recorded_order_ts", "order_ts")
            .select(orders.columns))


def replace_month(frame: DataFrame, draft_name: str, month: Month, time: str) -> None:
    """Swap the month's rows in one commit, so no version of the table lacks them."""
    frame.writeTo(draft_name).overwrite(F.expr(month.covers(time)))


def count_other_months(frame: DataFrame, month: Month, time: str) -> int:
    return frame.filter(f"NOT {month.covers(time)}").count()


def reprocess(lake: Lake, data: Path, month: Month, run_id: str) -> None:
    spark = lake.spark
    files = contract.check_files(data).files
    logger.info("%s files match their expected columns", f"{files:,}")
    products = sources.read_products(spark, data)
    old_events, new_events = read_raw_events(spark, data, month)
    raw_orders = read_raw_orders(spark, data, month)
    raw_event_ids = old_events.select("event_id").unionAll(new_events.select("event_id"))
    raw_event_count = raw_event_ids.count()
    if raw_event_count == 0:
        raise ContractError(f"Month {month}", ["the exports hold no events for it"])

    for table in (ORDER_LINES, EVENTS):
        lake.open_draft(table)
    replace_month(cleaning.clean_orders(raw_orders, products), lake.draft_name(ORDER_LINES),
                  month, "order_ts")
    order_lines = lake.read_draft(ORDER_LINES).filter(month.covers("order_ts"))
    corrections, _ = cleaning.split_corrections(sources.read_corrections(spark, data), order_lines)
    corrections = corrections.cache()
    correction_count = corrections.count()
    merge_corrections(lake, corrections)
    logger.info("order lines drafted, %s corrections applied", f"{correction_count:,}")
    replace_events(cleaning.clean_events(old_events, new_events, products),
                   lake.draft_name(EVENTS), month.covers("event_ts"))
    logger.info("events drafted")

    all_lines, all_events = lake.read_draft(ORDER_LINES), lake.read_draft(EVENTS)
    order_lines = all_lines.filter(month.covers("order_ts"))
    events = all_events.filter(month.covers("event_ts"))
    contract.check_cleaned(order_lines, events, products)
    line_count = order_lines.count()
    nearby_events = all_events.filter(month.covers("event_ts", MONTH_EDGE_MINUTES))
    record_checks(lake, run_id, [
        Check("events: raw less resent copies",
              raw_event_count - count_extra_copies(raw_event_ids, ["event_id"]), events.count()),
        Check("order lines: raw less repeated copies",
              raw_orders.count() - count_extra_copies(raw_orders, cleaning.LINE_KEY), line_count),
        Check("corrections applied", correction_count, count_applied(corrections, order_lines)),
        Check("purchase events match order lines", line_count,
              nearby_events.filter("event_type = 'purchase'")
              .join(order_lines.select("order_id").distinct(), "order_id", "left_semi").count()),
        Check("orders far from their purchase event", 0,
              count_orders_far_from_purchase(nearby_events, order_lines)),
        Check("events in other months", count_other_months(lake.read(EVENTS), month, "event_ts"),
              count_other_months(all_events, month, "event_ts")),
        Check("order lines in other months",
              count_other_months(lake.read(ORDER_LINES), month, "order_ts"),
              count_other_months(all_lines, month, "order_ts")),
    ])
    lake.publish_draft(ORDER_LINES)
    lake.publish_draft(EVENTS)


def run(spark: SparkSession, data: Path, namespace: str, month: Month) -> None:
    lake = Lake(spark, namespace)
    if not lake.is_built():
        raise ContractError(f"Namespace {namespace}", ["run rebuild_history.py first"])
    with recorded_run(lake, "month", f"{data.name} {month}") as run_id:
        reprocess(lake, data, month, run_id)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True, help="raw export folder")
    parser.add_argument("--month", type=Month.parse, required=True, help="such as 2026-03")
    parser.add_argument("--namespace", default="curated", type=namespace_argument,
                        help="where the tables are")
    arguments = parser.parse_args()
    if not arguments.data.is_dir():
        parser.error(f"{arguments.data} is not a folder")
    return arguments


def main() -> int:
    arguments = parse_arguments()
    return run_command("reprocess_month", lambda spark: run(
        spark, arguments.data, arguments.namespace, arguments.month))


if __name__ == "__main__":
    sys.exit(main())
