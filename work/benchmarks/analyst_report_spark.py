"""The analyst's Pandas report, done the same way in Spark, to compare the two tools.

    spark-submit analyst_report_spark.py --data /home/jovyan/data/history
    spark-submit analyst_report_spark.py --data /home/jovyan/data/dev --compare pandas.csv

Keeps her script's logic, mistakes included: raw rows, no corrections, and no
translation of the new platform's event names. Its figures must not be used.
"""

import argparse
import csv
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import cleaning, sources
from kloudkart.promotions import promotion_windows, rows_in_windows

COUNTS = ["views", "cart_adds", "purchases", "orders"]


def promotion_report(spark: SparkSession, data: Path) -> DataFrame:
    products = sources.read_products(spark, data)
    promotions = sources.read_promotions(spark, data)
    windows = promotion_windows(promotions)
    columns = ["product_id", "event_type", "event_ts"]
    events = sources.read_old_platform_events(spark, data).select(columns).unionByName(
        sources.read_new_platform_events(spark, data).select(columns)
        .withColumn("event_ts", F.col("event_ts").cast("timestamp_ntz")))
    in_window = rows_in_windows(cleaning.add_category(events, products), windows, "event_ts")
    shoppers = in_window.groupBy("promo_code").agg(
        F.count_if(F.expr("event_type = 'page_view'")).alias("views"),
        F.count_if(F.expr("event_type = 'cart_add'")).alias("cart_adds"),
        F.count_if(F.expr("event_type = 'purchase'")).alias("purchases"))
    lines = sources.read_orders(spark, data).filter("status <> 'cancelled'").select(
        "order_id", "product_id", "order_ts",
        F.expr("quantity * unit_price_ghs - discount_ghs").alias("revenue"))
    sales = (rows_in_windows(cleaning.add_category(lines, products), windows, "order_ts")
             .groupBy("promo_code").agg(F.count_distinct("order_id").alias("orders"),
                                        F.sum("revenue").alias("revenue_ghs")))
    return (promotions.select("promo_code").join(shoppers, "promo_code", "left")
            .join(sales, "promo_code", "left").fillna(0))


def count_differences(report: dict[str, dict], pandas_report: Path) -> int:
    with pandas_report.open(newline="", encoding="utf-8") as report_file:
        theirs = {row["promo_code"]: row for row in csv.DictReader(report_file)}
    return sum(
        code not in theirs
        or any(int(theirs[code][name]) != row[name] for name in COUNTS)
        or abs(float(theirs[code]["revenue_ghs"]) - float(row["revenue_ghs"])) > 0.01
        for code, row in report.items()) + len(theirs.keys() - report.keys())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--compare", type=Path, help="the Pandas script's output file")
    arguments = parser.parse_args()
    spark = (SparkSession.builder.appName("analyst_report")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    started = time.monotonic()
    report = {row.promo_code: row.asDict()
              for row in promotion_report(spark, arguments.data).collect()}
    seconds = time.monotonic() - started
    status = Path(f"/proc/{spark._jvm.java.lang.ProcessHandle.current().pid()}/status")
    peak = next(line for line in status.read_text().splitlines() if line.startswith("VmHWM"))
    print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} {spark.sparkContext.applicationId}"
          f" {arguments.data.name}: {len(report)} promotions in {seconds:.0f} s,"
          f" Spark's peak memory {int(peak.split()[1]) / 1024:,.0f} MiB,"
          f" revenue {sum(row['revenue_ghs'] for row in report.values()):,.2f}")
    different = count_differences(report, arguments.compare) if arguments.compare else 0
    if arguments.compare:
        print(f"promotions that differ from the Pandas report: {different} of {len(report)}")
    spark.stop()
    return 1 if different else 0


if __name__ == "__main__":
    sys.exit(main())
