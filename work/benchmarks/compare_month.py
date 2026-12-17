"""Compare one month between the published tables and an earlier version of them.

    spark-submit compare_month.py --month 2026-03 --events-version ID --lines-version ID

Every column of every row goes into the fingerprint, whatever order rows are in.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart.months import Month


def fingerprint(spark: SparkSession, table: str, time: str, month: Month,
                version: int | None) -> tuple[int, int]:
    """Return the month's row count and the sum of its row hashes."""
    reader = spark.read.option("versionAsOf", version) if version else spark.read
    rows = reader.table(table).filter(month.covers(time))
    row_hash = F.xxhash64(*sorted(rows.columns)).cast("decimal(38, 0)")
    return tuple(rows.agg(F.count("*"), F.sum(row_hash)).first())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", type=Month.parse, required=True)
    parser.add_argument("--events-version", type=int, required=True)
    parser.add_argument("--lines-version", type=int, required=True)
    arguments = parser.parse_args()

    spark = (SparkSession.builder.appName("compare_month")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    same = True
    for table, time, version in (
            ("lake.curated.events", "event_ts", arguments.events_version),
            ("lake.curated.order_lines", "order_ts", arguments.lines_version)):
        earlier = fingerprint(spark, table, time, arguments.month, version)
        current = fingerprint(spark, table, time, arguments.month, None)
        outcome = "identical" if earlier == current else "DIFFERENT"
        same = same and earlier == current
        print(f"{arguments.month} {table}: version {version} has {earlier[0]:,} rows, "
              f"published has {current[0]:,} rows, {outcome}")
    spark.stop()
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
