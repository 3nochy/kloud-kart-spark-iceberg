"""Make the two changes asked for after the first build, on the tables as they are.

    spark-submit evolve_tables.py --data /home/jovyan/data/history

1. Order lines get a correction_reason column, filled in from Finance's file.
   Only the files holding corrected lines are rewritten.
2. Events are also split by category. Older files keep their monthly layout;
   only the months of Adwoa's last 90 days are rewritten in the new one.

Running it again changes nothing. A rebuild gives the same tables (ADR-006).
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from kloudkart import cleaning, sources
from kloudkart.contract import ContractError
from kloudkart.corrections import count_applied
from kloudkart.reconcile import Check
from kloudkart.runs import logger, namespace_argument, record_checks, recorded_run, run_command
from kloudkart.tables import CATALOG, EVENTS, ORDER_LINES, Lake

RECENT_DAYS = 90


def fill_in_reasons(lake: Lake, data: Path, run_id: str) -> None:
    """Copy each correction's reason onto its line, in a draft checked before publishing."""
    lake.open_draft(ORDER_LINES)
    corrections, _ = cleaning.split_corrections(sources.read_corrections(lake.spark, data),
                                                lake.read_draft(ORDER_LINES))
    corrections = corrections.cache()
    # Only lines still missing their reason, so a second run rewrites no file. Worked
    # out first, because a merge cannot read the table it is writing to.
    (corrections.join(lake.read_draft(ORDER_LINES), cleaning.LINE_KEY)
     .filter("correction_reason IS DISTINCT FROM reason")
     .select(*cleaning.LINE_KEY, "reason").localCheckpoint()
     .createOrReplaceTempView("missing_reasons"))
    lake.spark.sql(f"""
        MERGE INTO {lake.draft_name(ORDER_LINES)} AS line
        USING missing_reasons AS fix
        ON line.order_id = fix.order_id AND line.line_no = fix.line_no
        WHEN MATCHED THEN UPDATE SET correction_reason = fix.reason
    """)
    published, draft = lake.read(ORDER_LINES), lake.read_draft(ORDER_LINES)
    record_checks(lake, run_id, [
        Check("corrected lines with their amount and reason", corrections.count(),
              count_applied(corrections, draft)),
        Check("lines with a reason but no correction", 0,
              draft.filter("correction_reason IS NOT NULL")
              .join(corrections, cleaning.LINE_KEY, "left_anti").count()),
        Check("lines changed apart from their reason", 0,
              differences(published.drop("correction_reason"),
                          draft.drop("correction_reason"))),
    ])
    lake.publish_draft(ORDER_LINES)


def differences(before: DataFrame, after: DataFrame) -> int:
    return before.exceptAll(after).count() + after.exceptAll(before).count()


def recent_months_start(lake: Lake) -> str:
    """The first day of the month in which the last 90 days begin."""
    return lake.read(EVENTS).selectExpr(
        f"date_trunc('MONTH', max(event_ts) - INTERVAL {RECENT_DAYS} DAYS)").first()[0]


def rewrite_recent_events(lake: Lake, run_id: str) -> None:
    """Rewrite the recent months' events in the new layout, sorted by time as before."""
    start = recent_months_start(lake)
    recent = f"event_ts >= TIMESTAMP_NTZ'{start:%Y-%m-%d %H:%M:%S}'"
    current_spec = lake.iceberg_table(EVENTS).spec().specId()
    in_old_layout = (lake.spark.table(f"{lake.name(EVENTS)}.files")
                     .filter(f"spec_id <> {current_spec}")
                     .filter(f"readable_metrics.event_ts.upper_bound >= TIMESTAMP_NTZ'{start}'")
                     .count())
    if in_old_layout == 0:
        logger.info("events since %s are already in the new layout", f"{start:%Y-%m-%d}")
        return
    before = lake.read(EVENTS).filter(recent)
    expected_rows = before.count()
    lake.spark.sql(f"""CALL {CATALOG}.system.rewrite_data_files(
        table => '{lake.namespace}.{EVENTS}', strategy => 'sort',
        sort_order => 'event_ts, event_id', where => "{recent}",
        options => map('rewrite-all', 'true'))""")
    logger.info("%s files of events since %s rewritten", in_old_layout, f"{start:%Y-%m-%d}")
    record_checks(lake, run_id, [
        Check("recent events after the rewrite", expected_rows,
              lake.read(EVENTS).filter(recent).count()),
    ])


def run(spark: SparkSession, data: Path, namespace: str) -> None:
    lake = Lake(spark, namespace)
    if not lake.is_built():
        raise ContractError(f"Namespace {namespace}", ["run rebuild_history.py first"])
    with recorded_run(lake, "evolve", data.name) as run_id:
        for change in lake.make_later_changes():
            logger.info("changed %s", change)
        fill_in_reasons(lake, data, run_id)
        rewrite_recent_events(lake, run_id)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True,
                        help="raw export folder, for Finance's corrections")
    parser.add_argument("--namespace", default="curated", type=namespace_argument,
                        help="where the tables are")
    arguments = parser.parse_args()
    if not arguments.data.is_dir():
        parser.error(f"{arguments.data} is not a folder")
    return arguments


def main() -> int:
    arguments = parse_arguments()
    return run_command("evolve_tables",
                       lambda spark: run(spark, arguments.data, arguments.namespace))


if __name__ == "__main__":
    sys.exit(main())
