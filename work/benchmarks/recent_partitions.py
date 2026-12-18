"""Compare new partitionings for Adwoa's last-90-days questions, applied as Iceberg evolution.

    spark-submit recent_partitions.py

For each candidate, copies the events from January 2026 in today's layout, changes
the partitioning, and rewrites only the months her window touches. Older months keep
their files, as they would in the curated table. Then it runs her questions.
"""

import statistics
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from file_layouts import RUNS, fingerprint, measured
from kloudkart.cleaning import EVENT_TASKS, SLICE_OF_EVENT
from kloudkart.tables import DEFINITIONS, EVENTS

SOURCE = "lake.curated.events"
TABLE = "lake.experiments.recent"
COPY_FROM = "2026-01-01"
WINDOW_FROM = "2026-07-03"  # 90 days before the last event
REWRITE_FROM = "2026-07-01"  # the window's months, whole

CANDIDATES = {
    "no change: month": [],
    "month and category": ["ADD PARTITION FIELD category"],
    "day": ["REPLACE PARTITION FIELD event_ts_month WITH days(event_ts)"],
    "day and category": ["REPLACE PARTITION FIELD event_ts_month WITH days(event_ts)",
                         "ADD PARTITION FIELD category"],
}

WINDOW = f"event_ts >= TIMESTAMP_NTZ'{WINDOW_FROM} 00:00:00'"
QUERIES = {
    "90 days by day and category": f"""SELECT to_date(event_ts), category, event_type, count(*)
        FROM {{table}} WHERE {WINDOW} GROUP BY ALL""",
    "one category, 90 days": f"""SELECT to_date(event_ts), event_type, count(*)
        FROM {{table}} WHERE {WINDOW} AND category = 'Appliances' GROUP BY ALL""",
    "one day by category": """SELECT category, event_type, count(*) FROM {table}
        WHERE event_ts >= TIMESTAMP_NTZ'2026-09-15 00:00:00'
          AND event_ts < TIMESTAMP_NTZ'2026-09-16 00:00:00' GROUP BY ALL""",
    "every month": """SELECT date_trunc('MONTH', event_ts), event_type, count(*)
        FROM {table} GROUP BY ALL""",
}


def copy_in_todays_layout(spark: SparkSession) -> None:
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"CREATE TABLE {TABLE} {DEFINITIONS[EVENTS]}")
    (spark.table(SOURCE).filter(f"event_ts >= TIMESTAMP_NTZ'{COPY_FROM} 00:00:00'")
     .withColumn("slice", F.expr(SLICE_OF_EVENT)).repartitionById(EVENT_TASKS, "slice")
     .sortWithinPartitions("event_ts", "event_id").drop("slice")
     .writeTo(TABLE).option("distribution-mode", "none").option("fanout-enabled", "true")
     .append())


def files(spark: SparkSession) -> set[str]:
    return {row.file_path for row in spark.sql(f"SELECT file_path FROM {TABLE}.files").collect()}


def evolve(spark: SparkSession, changes: list[str]) -> tuple[float, int]:
    """Change the partitioning, then rewrite the window's months. Returns seconds and files."""
    for change in changes:
        spark.sql(f"ALTER TABLE {TABLE} {change}")
    if not changes:
        return 0.0, 0
    with measured(spark) as figures:
        rewritten = spark.sql(f"""CALL lake.system.rewrite_data_files(
            table => '{TABLE.removeprefix("lake.")}', strategy => 'sort',
            sort_order => 'event_ts, event_id',
            where => "event_ts >= TIMESTAMP_NTZ'{REWRITE_FROM} 00:00:00'",
            options => map('rewrite-all', 'true'))""").first().rewritten_data_files_count
    return figures["seconds"], rewritten


def main() -> int:
    spark = (SparkSession.builder.appName("recent_partitions")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.experiments")
    print(f"recent_partitions, {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC,"
          f" {spark.sparkContext.applicationId}. Events from {COPY_FROM}; window from"
          f" {WINDOW_FROM}. Queries: median of {RUNS} after a warm-up.")
    print(f"{'partitioning':<20} {'rewrite s':>9} {'replaced':>8} {'kept':>5} {'files':>6}"
          f" {'window files':>12} {'window avg MiB':>14}"
          + "".join(f" | {name + ' s':>29} {'read MiB':>8}" for name in QUERIES), flush=True)
    copy_in_todays_layout(spark)
    expected = {name: fingerprint(spark.sql(query.format(table=TABLE)))
                for name, query in QUERIES.items()}
    for name, changes in CANDIDATES.items():
        if changes:
            copy_in_todays_layout(spark)
        before = files(spark)
        seconds, replaced = evolve(spark, changes)
        kept = len(before & files(spark))
        total, window, window_mib = spark.sql(f"""SELECT count(*),
            count_if(readable_metrics.event_ts.lower_bound >= TIMESTAMP_NTZ'{REWRITE_FROM}'),
            sum(CASE WHEN readable_metrics.event_ts.lower_bound >= TIMESTAMP_NTZ'{REWRITE_FROM}'
                THEN file_size_in_bytes END) / 1048576 FROM {TABLE}.files""").first()
        row = (f"{name:<20} {seconds:>9.0f} {replaced:>8} {kept:>5} {total:>6}"
               f" {window:>12} {window_mib / window:>14.2f}")
        for query_name, query in QUERIES.items():
            runs = []
            for _ in range(RUNS + 1):
                with measured(spark) as figures:
                    result = fingerprint(spark.sql(query.format(table=TABLE)))
                runs.append(figures)
                if result != expected[query_name]:
                    raise AssertionError(f"{name}: {query_name} gave a different answer")
            kept_runs = runs[1:]
            row += (f" | {statistics.median(run['seconds'] for run in kept_runs):>29.2f}"
                    f" {statistics.median(run['mib'] for run in kept_runs):>8,.1f}")
        print(row, flush=True)
    spark.sql(f"DROP TABLE {TABLE} PURGE")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
