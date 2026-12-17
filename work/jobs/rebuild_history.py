"""Rebuild the whole curated history from the raw exports.

    spark-submit rebuild_history.py --data /home/jovyan/data/history

Readers keep the previous version until every check has passed. The run log
shows whether a run finished: a run with "started" but no "published" did not.
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from kloudkart import cleaning, contract, sources
from kloudkart.contract import RawExport
from kloudkart.corrections import count_applied, describe_rejected, merge_for_audit
from kloudkart.reconcile import Check, count_extra_copies, count_orders_far_from_purchase
from kloudkart.runs import logger, record_checks, recorded_run, run_command
from kloudkart.tables import (EVENTS, ORDER_LINES, PRODUCTS, PROMOTIONS, REJECTED_ROWS, Lake,
                              replace_all, replace_events)


def draft_orders(lake: Lake, raw_orders: DataFrame, products: DataFrame) -> None:
    lake.open_draft(ORDER_LINES)
    replace_all(cleaning.clean_orders(raw_orders, products), lake.draft_name(ORDER_LINES))
    logger.info("order lines drafted")


def draft_events(lake: Lake, data: Path, products: DataFrame) -> None:
    lake.open_draft(EVENTS)
    events = cleaning.clean_events(sources.read_old_platform_events(lake.spark, data),
                                   sources.read_new_platform_events(lake.spark, data), products)
    replace_events(events, lake.draft_name(EVENTS))
    logger.info("events drafted")


def reconcile(lake: Lake, data: Path, export: RawExport, raw_orders: DataFrame,
              applicable: DataFrame, rejected_count: int) -> list[Check]:
    order_lines, events = lake.read_draft(ORDER_LINES), lake.read_draft(EVENTS)
    raw_event_ids = (sources.read_old_platform_events(lake.spark, data).select("event_id")
                     .unionAll(sources.read_new_platform_events(lake.spark, data)
                               .select("event_id")))
    corrections = sources.read_corrections(lake.spark, data)
    repeated_corrections = count_extra_copies(corrections, corrections.columns)
    line_count = order_lines.count()
    return [
        Check("events: raw less resent copies",
              export.event_rows - count_extra_copies(raw_event_ids, ["event_id"]),
              events.count()),
        Check("order lines: raw less repeated copies",
              export.order_rows - count_extra_copies(raw_orders, cleaning.LINE_KEY), line_count),
        Check("corrections: raw less repeats and rejected",
              corrections.count() - repeated_corrections - rejected_count,
              count_applied(applicable, order_lines)),
        Check("purchase events match order lines", line_count,
              events.filter("event_type = 'purchase'").count()),
        Check("orders far from their purchase event", 0,
              count_orders_far_from_purchase(events, order_lines)),
    ]


def rebuild(lake: Lake, data: Path, run_id: str) -> None:
    export = contract.check_files(data)
    logger.info("%s files match their expected columns", f"{export.files:,}")
    spark = lake.spark
    products = sources.read_products(spark, data)
    raw_orders = sources.read_orders(spark, data)

    draft_orders(lake, raw_orders, products)
    applicable, rejected = cleaning.split_corrections(
        sources.read_corrections(spark, data), lake.read_draft(ORDER_LINES))
    # Cached because the merge changes the draft these were matched against.
    applicable, rejected = applicable.cache(), rejected.cache()
    rejected_count = rejected.count()
    logger.info("corrections: %s to apply, %s rejected", applicable.count(), rejected_count)
    audit_versions = merge_for_audit(lake, applicable)
    draft_events(lake, data, products)

    contract.check_cleaned(lake.read_draft(ORDER_LINES), lake.read_draft(EVENTS), products)
    logger.info("drafts pass the row and price checks")
    record_checks(lake, run_id,
                  reconcile(lake, data, export, raw_orders, applicable, rejected_count))

    replace_all(products, lake.name(PRODUCTS))
    replace_all(sources.read_promotions(spark, data), lake.name(PROMOTIONS))
    replace_all(describe_rejected(rejected, run_id), lake.name(REJECTED_ROWS))
    lake.publish_draft(ORDER_LINES)
    lake.publish_draft(EVENTS)
    for tag, version in audit_versions.items():
        lake.tag(ORDER_LINES, tag, version)


def run(spark: SparkSession, data: Path, namespace: str) -> None:
    lake = Lake(spark, namespace)
    lake.create_tables()
    with recorded_run(lake, "rebuild", data.name) as run_id:
        rebuild(lake, data, run_id)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True, help="raw export folder")
    parser.add_argument("--namespace", default="curated",
                        help="where to build; use another name for a trial run")
    arguments = parser.parse_args()
    if not arguments.data.is_dir():
        parser.error(f"{arguments.data} is not a folder")
    if not arguments.namespace.isidentifier():
        parser.error("--namespace may only use letters, digits and underscores")
    return arguments


def main() -> int:
    arguments = parse_arguments()
    return run_command("rebuild_history",
                       lambda spark: run(spark, arguments.data, arguments.namespace))


if __name__ == "__main__":
    sys.exit(main())
