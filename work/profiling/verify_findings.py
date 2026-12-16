"""Confirm the findings that the first profiling pass left open.

Covers the quiet days around the platform move, the app clock rule, how purchase
events relate to order lines, and the effects on ordinary comparison days.
"""

import sys

from measure_effects import (APP_CLOCK_AHEAD, LINE_KEY, NOTHING, clean_orders, order_totals,
                             platform_events, show_effect)
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from reporting import parse_data_folder, show, start_session

from kloudkart import sources

QUIETEST_DAYS_SHOWN = 6
SECONDS_PER_HOUR = 3600
RESENT_FROM, RESENT_UNTIL = "2026-02-10", "2026-02-12"


def show_quiet_days(events: DataFrame, clean: DataFrame) -> None:
    event_days = (events.groupBy(F.to_date("event_ts").alias("day"))
                  .agg(F.count("*").alias("events")))
    order_days = (clean.groupBy(F.to_date("order_ts").alias("day"))
                  .agg(F.count_distinct("order_id").alias("orders")))
    show("Quietest days: events and orders",
         event_days.join(order_days, "day", "full_outer")
         .orderBy("events").limit(QUIETEST_DAYS_SHOWN))


def check_clock_rule(events: DataFrame, raw_orders: DataFrame) -> None:
    purchases = (events.filter("order_id IS NOT NULL").groupBy("order_id")
                 .agg(F.min("event_ts").alias("purchase_ts")))
    placed = (raw_orders.withColumn("rule_applies", F.expr(APP_CLOCK_AHEAD))
              .withColumn("corrected_ts", F.expr(
                  "CASE WHEN rule_applies THEN order_ts - INTERVAL 1 HOUR ELSE order_ts END"))
              .groupBy("order_id").agg(F.min("corrected_ts").alias("corrected_ts"),
                                       F.max("rule_applies").alias("rule_applies")))
    hours = (F.col("corrected_ts").cast("timestamp").cast("long")
             - F.col("purchase_ts").cast("timestamp").cast("long")) / SECONDS_PER_HOUR
    show("After the clock rule: hours left between purchase event and order record",
         placed.join(purchases, "order_id")
         .groupBy("rule_applies", F.round(hours).cast("int").alias("hours_apart"))
         .agg(F.count("*").alias("orders")).orderBy("rule_applies", "hours_apart"))


def compare_purchases_with_lines(events: DataFrame, clean: DataFrame) -> None:
    purchases = events.filter("event_type = 'purchase'")
    show("Purchase events against order lines",
         purchases.agg(F.count("*").alias("purchase_events"),
                       F.count_distinct("platform", "event_id").alias("distinct_purchase_events"))
         .crossJoin(clean.agg(F.count("*").alias("distinct_order_lines"),
                              F.count_distinct("order_id").alias("orders"))))


def show_resent_days(events: DataFrame) -> None:
    show("The resent days: view events with and without the copies",
         events.filter("event_type = 'view'")
         .filter(F.to_date("event_ts").between(RESENT_FROM, RESENT_UNTIL))
         .groupBy(F.to_date("event_ts").alias("day"))
         .agg(F.count("*").alias("views_as_exported"),
              F.count_distinct("event_id").alias("views_without_copies")).orderBy("day"))


def main() -> int:
    data = parse_data_folder(__doc__)
    spark = start_session("verify_findings", data)
    categories = F.broadcast(sources.read_products(spark, data).select("product_id", "category"))
    promotions = sources.read_promotions(spark, data).select(
        F.col("promo_code").alias("promotion"), F.col("category").alias("promotion_category"),
        "starts_at_local", "ends_at_local")
    events = platform_events(spark, data)
    raw_orders = sources.read_orders(spark, data).join(categories, "product_id")
    clean = clean_orders(raw_orders, sources.read_corrections(spark, data), NOTHING)

    show_effect("Every order problem left in, as the analyst's script reads the exports",
                order_totals(clean, promotions), order_totals(raw_orders, promotions),
                ["orders", "revenue_ghs"])
    show("Promotion revenue as exported and corrected, largest differences",
         order_totals(clean, promotions).alias("clean")
         .join(order_totals(raw_orders, promotions).alias("raw"), "promotion")
         .select("promotion", F.col("raw.revenue_ghs").alias("as_exported_ghs"),
                 F.col("clean.revenue_ghs").alias("corrected_ghs"),
                 F.expr("raw.revenue_ghs - clean.revenue_ghs").alias("difference_ghs"))
         .orderBy(F.desc(F.abs("difference_ghs"))).limit(8))
    show_resent_days(events)
    compare_purchases_with_lines(events, clean)
    show_quiet_days(events, clean)
    check_clock_rule(events, raw_orders)
    show("Order lines after keeping the newest copy",
         raw_orders.agg(F.count("*").alias("raw_lines"))
         .crossJoin(raw_orders.dropDuplicates(LINE_KEY).agg(F.count("*").alias("kept_lines"))))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
