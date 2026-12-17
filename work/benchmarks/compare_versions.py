"""Compare the published tables with an earlier version of them, whole or for one month.

    spark-submit compare_versions.py --events-version ID --lines-version ID [--month 2026-03]

Every column of every row goes into the fingerprint, whatever order rows are in.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart.months import Month


def fingerprint(spark: SparkSession, table: str, time: str, month: Month | None,
                version: int | None) -> tuple[int, int]:
    """Return the row count and the sum of its row hashes."""
    reader = spark.read.option("versionAsOf", version) if version else spark.read
    rows = reader.table(table).filter(month.covers(time) if month else "true")
    row_hash = F.xxhash64(*sorted(rows.columns)).cast("decimal(38, 0)")
    return tuple(rows.agg(F.count("*"), F.sum(row_hash)).first())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", type=Month.parse, help="compare only this month")
    parser.add_argument("--events-version", type=int, required=True)
    parser.add_argument("--lines-version", type=int, required=True)
    arguments = parser.parse_args()

    spark = (SparkSession.builder.appName("compare_versions")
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
        print(f"{arguments.month or 'all months'} {table}:"
              f" version {version} has {earlier[0]:,} rows,"
              f" published has {current[0]:,} rows, {outcome}")
    spark.stop()
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
