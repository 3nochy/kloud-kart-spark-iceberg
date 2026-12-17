"""Time the slowest step of the rebuild, cleaning and writing the events, one setting at a time.

    spark-submit tune_events.py --method one-shuffle
    spark-submit tune_events.py --method two-shuffles --aqe off --shuffle-partitions 800

Writes to a table of its own in lake.experiments, checks its row count and drops
it. Run stage_report.py on the application id it prints to see the stages.
"""

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import cleaning, sources
from kloudkart.tables import DEFINITIONS, EVENTS, replace_events

TABLE = "lake.experiments.tune_events"
EXPECTED_ROWS = 107_493_893


def two_shuffles(old: DataFrame, new: DataFrame, products: DataFrame) -> DataFrame:
    """The first version: shuffle by event id to remove copies, then by month to write."""
    events = cleaning.combine_events(old, new).dropDuplicates(["event_id"])
    return cleaning.add_category(events, products).select(cleaning.EVENT_COLUMNS)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--method", choices=["two-shuffles", "one-shuffle"], required=True)
    parser.add_argument("--aqe", choices=["on", "off"], default="on")
    parser.add_argument("--shuffle-partitions", type=int, default=200)
    parser.add_argument("--data", type=Path, default=Path("/home/jovyan/data/history"))
    arguments = parser.parse_args()

    spark = (SparkSession.builder.appName("tune_events")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", arguments.aqe == "on")
             .config("spark.sql.shuffle.partitions", arguments.shuffle_partitions)
             .getOrCreate())
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.experiments")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"CREATE TABLE {TABLE} {DEFINITIONS[EVENTS]}")

    started = time.monotonic()
    raw = (sources.read_old_platform_events(spark, arguments.data),
           sources.read_new_platform_events(spark, arguments.data),
           sources.read_products(spark, arguments.data))
    if arguments.method == "one-shuffle":
        replace_events(cleaning.clean_events(*raw), TABLE)
    else:
        two_shuffles(*raw).writeTo(TABLE).overwrite(F.lit(True))
    seconds = time.monotonic() - started

    rows = spark.table(TABLE).count()
    files, mib = spark.sql(f"SELECT count(*), sum(file_size_in_bytes) / 1048576"
                           f" FROM {TABLE}.files").first()
    outcome = "ok" if rows == EXPECTED_ROWS else f"WRONG, expected {EXPECTED_ROWS:,}"
    print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} {spark.sparkContext.applicationId}"
          f" method={arguments.method} aqe={arguments.aqe}"
          f" shuffle_partitions={arguments.shuffle_partitions}: {seconds:.0f} s,"
          f" {files} files, {mib:,.0f} MiB, {rows:,} rows {outcome}")
    spark.sql(f"DROP TABLE {TABLE} PURGE")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
