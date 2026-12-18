"""Describe the curated tables before and after evolve_tables.py, to show what it changed.

    spark-submit evolution_evidence.py --files /tmp/files_before.json
    spark-submit ../jobs/evolve_tables.py --data /home/jovyan/data/history
    spark-submit evolution_evidence.py --files /tmp/files_before.json --compare

Prints the columns, the partition layouts in use, the corrections' reasons, revenue at
the two audit versions and the time of Adwoa's questions. With --compare, also which
data files were kept and which replaced, by month.
"""

import argparse
import json
import statistics
import sys
from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession

from file_layouts import RUNS, measured
from kloudkart.tables import EVENTS, ORDER_LINES, Lake

QUESTIONS = {
    "90 days by day and category": """SELECT to_date(event_ts), category, event_type, count(*)
        FROM {events} WHERE event_ts >= TIMESTAMP_NTZ'2026-07-03 00:00:00' GROUP BY ALL""",
    "one category, 90 days": """SELECT to_date(event_ts), event_type, count(*) FROM {events}
        WHERE event_ts >= TIMESTAMP_NTZ'2026-07-03 00:00:00' AND category = 'Appliances'
        GROUP BY ALL""",
    "one day by category": """SELECT category, event_type, count(*) FROM {events}
        WHERE event_ts >= TIMESTAMP_NTZ'2026-09-15 00:00:00'
          AND event_ts < TIMESTAMP_NTZ'2026-09-16 00:00:00' GROUP BY ALL""",
}


def data_files(lake: Lake) -> dict[str, dict[str, str]]:
    """Every data file of each table, with its month and partition layout."""
    found = {}
    for table, time in ((EVENTS, "event_ts"), (ORDER_LINES, "order_ts")):
        rows = lake.spark.sql(f"""SELECT file_path, spec_id,
            date_format(readable_metrics.{time}.lower_bound, 'yyyy-MM') AS month
            FROM {lake.name(table)}.files""").collect()
        found[table] = {row.file_path: f"{row.month} layout {row.spec_id}" for row in rows}
    return found


def describe(lake: Lake) -> None:
    spark = lake.spark
    for table in (EVENTS, ORDER_LINES):
        fields = [field.toString() for field in lake.iceberg_table(table).spec().fields()]
        print(f"{table}: {len(lake.read(table).columns)} columns, new files split by"
              f" {', '.join(fields)}")
    for table, months in data_files(lake).items():
        layouts = Counter(month.split(" ", 1)[1] for month in months.values())
        print(f"{table}: {len(months)} data files, " + ", ".join(
            f"{count} in {layout}" for layout, count in sorted(layouts.items())))
    if lake.has(ORDER_LINES, "column correction_reason"):
        for row in spark.sql(f"""SELECT correction_reason, count(*) AS lines
                FROM {lake.name(ORDER_LINES)} GROUP BY 1 ORDER BY 2 DESC""").collect():
            print(f"order lines with reason {row.correction_reason!r}: {row.lines:,}")
    for tag in ("before_corrections", "after_corrections", "main"):
        version = "" if tag == "main" else f" VERSION AS OF '{tag}'"
        revenue = spark.sql(f"SELECT sum(revenue_ghs) FROM {lake.name(ORDER_LINES)}{version}"
                            ).first()[0]
        print(f"order line revenue at {tag}: GHS {revenue:,}")
    for name, question in QUESTIONS.items():
        runs = []
        for _ in range(RUNS + 1):
            with measured(spark) as figures:
                spark.sql(question.format(events=lake.name(EVENTS))).collect()
            runs.append(figures)
        print(f"{name}: {statistics.median(run['seconds'] for run in runs[1:]):.2f} s,"
              f" {statistics.median(run['mib'] for run in runs[1:]):.1f} MiB read,"
              f" median of {RUNS} after a warm-up")


def compare(before: dict[str, dict[str, str]], after: dict[str, dict[str, str]]) -> None:
    for table in (EVENTS, ORDER_LINES):
        kept = before[table].keys() & after[table].keys()
        replaced = Counter(before[table][path].split()[0]
                           for path in before[table].keys() - kept)
        written = Counter(after[table][path] for path in after[table].keys() - kept)
        print(f"{table}: {len(kept)} of {len(before[table])} files kept unchanged")
        print(f"  replaced, by month: {dict(sorted(replaced.items()))}")
        print(f"  written, by month and layout: {dict(sorted(written.items()))}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--files", type=Path, required=True,
                        help="where the list of data files before the change is kept")
    parser.add_argument("--compare", action="store_true", help="compare with that list")
    parser.add_argument("--namespace", default="curated")
    arguments = parser.parse_args()
    spark = (SparkSession.builder.appName("evolution_evidence")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    lake = Lake(spark, arguments.namespace)
    describe(lake)
    if arguments.compare:
        compare(json.loads(arguments.files.read_text()), data_files(lake))
    else:
        arguments.files.write_text(json.dumps(data_files(lake)))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
