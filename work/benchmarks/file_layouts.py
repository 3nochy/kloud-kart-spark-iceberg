"""Compare ways of storing the curated events: file count, file size, compression, partitions.

    spark-submit file_layouts.py

Copies the published events into each layout, then runs three typical queries on
every copy. "Read" is what the Spark process asked the disk for, taken from the
operating system, because Spark's own input figure misses most Iceberg reads.
Files are in the operating system's cache, so times show work, not disk speed.
"""

import statistics
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.cleaning import EVENT_TASKS, SLICE_OF_EVENT
from kloudkart.tables import DEFINITIONS, EVENTS

SOURCE = "lake.curated.events"
TABLE = "lake.experiments.layout"
RUNS = 3
MIB = 1024 ** 2
BY_MONTH = "PARTITIONED BY (months(event_ts))"

QUERIES = {
    "one sale": """SELECT event_type, count(*) FROM {table}
        WHERE event_ts >= TIMESTAMP_NTZ'2026-08-14 20:00:00'
          AND event_ts < TIMESTAMP_NTZ'2026-08-14 22:00:00' AND category = 'Fashion'
        GROUP BY event_type""",
    "90 days": """SELECT to_date(event_ts), category, count(*) FROM {table}
        WHERE event_ts >= TIMESTAMP_NTZ'2026-07-03 00:00:00' GROUP BY ALL""",
    "two years": """SELECT date_trunc('MONTH', event_ts), event_type, count(*)
        FROM {table} GROUP BY ALL""",
}


@dataclass(frozen=True)
class Layout:
    name: str
    partitioning: str = BY_MONTH
    sort: tuple[str, ...] = ("event_ts", "event_id")
    codec: str = "zstd"
    options: dict[str, str] = field(default_factory=dict)


LAYOUTS = [
    Layout("chosen: month, by time, zstd"),
    Layout("not sorted by time", sort=("event_id",)),
    Layout("tiny files", options={"target-file-size-bytes": "200000"}),
    Layout("partitioned by day", partitioning="PARTITIONED BY (days(event_ts))"),
    Layout("no partitions", partitioning=""),
    Layout("snappy", codec="snappy"),
    Layout("gzip", codec="gzip"),
    Layout("uncompressed", codec="uncompressed"),
]


def bytes_read(spark: SparkSession) -> int:
    process = spark._jvm.java.lang.ProcessHandle.current().pid()
    lines = Path(f"/proc/{process}/io").read_text().splitlines()
    return int(next(line for line in lines if line.startswith("rchar")).split()[1])


@contextmanager
def measured(spark: SparkSession) -> Iterator[dict[str, float]]:
    figures = {}
    started, before = time.monotonic(), bytes_read(spark)
    yield figures
    figures["seconds"] = time.monotonic() - started
    figures["mib"] = (bytes_read(spark) - before) / MIB


def copy_into(spark: SparkSession, layout: Layout) -> float:
    """Write the events in a layout. Only the layout differs between copies, not the shuffle."""
    definition = DEFINITIONS[EVENTS].replace(BY_MONTH, layout.partitioning)
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"CREATE TABLE {TABLE} {definition}"
              f" TBLPROPERTIES ('write.parquet.compression-codec' = '{layout.codec}')")
    arranged = (spark.table(SOURCE).withColumn("slice", F.expr(SLICE_OF_EVENT))
                .repartitionById(EVENT_TASKS, "slice")
                .sortWithinPartitions(*layout.sort).drop("slice"))
    writer = (arranged.writeTo(TABLE).option("distribution-mode", "none")
              .option("fanout-enabled", "true"))
    for name, value in layout.options.items():
        writer = writer.option(name, value)
    with measured(spark) as figures:
        writer.append()
    return figures["seconds"]


def fingerprint(result: DataFrame) -> list[tuple]:
    return sorted(map(tuple, result.collect()), key=str)


def main() -> int:
    spark = (SparkSession.builder.appName("file_layouts")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.experiments")
    print(f"file_layouts, {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC,"
          f" {spark.sparkContext.applicationId}. Queries: median of {RUNS} after a warm-up.")
    print(f"{'layout':<30} {'files':>6} {'MiB':>6} {'avg MiB':>7} {'write s':>7}"
          + "".join(f" | {name + ' s':>11} {'read MiB':>8}" for name in QUERIES), flush=True)
    expected = {name: fingerprint(spark.sql(query.format(table=SOURCE)))
                for name, query in QUERIES.items()}
    for layout in LAYOUTS:
        write_seconds = copy_into(spark, layout)
        files, size = spark.sql(f"SELECT count(*), sum(file_size_in_bytes) / {MIB}"
                                f" FROM {TABLE}.files").first()
        row = f"{layout.name:<30} {files:>6,} {size:>6,.0f} {size / files:>7.2f}"
        row += f" {write_seconds:>7.0f}"
        for name, query in QUERIES.items():
            runs = []
            for _ in range(RUNS + 1):
                with measured(spark) as figures:
                    result = fingerprint(spark.sql(query.format(table=TABLE)))
                runs.append(figures)
                if result != expected[name]:
                    raise AssertionError(f"{layout.name}: {name} gave a different answer")
            kept = runs[1:]
            row += (f" | {statistics.median(run['seconds'] for run in kept):>11.2f}"
                    f" {statistics.median(run['mib'] for run in kept):>8,.1f}")
        print(row, flush=True)
    spark.sql(f"DROP TABLE {TABLE} PURGE")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
