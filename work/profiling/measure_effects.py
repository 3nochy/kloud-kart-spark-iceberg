"""Measure what each data problem would do to the promotion numbers if left in.

Builds the promotion totals from cleaned data, then again with one problem left
in at a time, and reports the difference. Nothing is written.
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from reporting import parse_data_folder, show, start_session

from kloudkart import sources

LINE_KEY = ["order_id", "line_no"]
WHOLESALE_CUSTOMER = "100001"
# Exports up to 2 May 2026 hold the app orders whose clock ran an hour ahead.
# The export date separates them from genuine orders just after midnight on 1 May.
APP_CLOCK_AHEAD = """
    channel = 'app' AND export_date <= DATE'2026-05-02'
    AND order_ts >= TIMESTAMP_NTZ'2025-03-01 01:00:00'
"""

NOTHING = "nothing"
REPEATED_EXPORT = "repeated export"
CLOCK = "app clock an hour ahead"
DISCOUNTS = "missing discounts"
NEW_NAMES = "new event names not recognised"
RESENT_EVENTS = "resent events"


def clean_orders(orders: DataFrame, corrections: DataFrame, left_in: str) -> DataFrame:
    """Apply every cleaning rule except the one for the problem being left in."""
    if left_in != REPEATED_EXPORT:
        newest_first = Window.partitionBy(*LINE_KEY).orderBy(F.desc("exported_at"))
        orders = (orders.withColumn("copy", F.row_number().over(newest_first))
                  .filter("copy = 1").drop("copy"))
    if left_in != CLOCK:
        orders = orders.withColumn("order_ts", F.expr(
            f"CASE WHEN {APP_CLOCK_AHEAD} THEN order_ts - INTERVAL 1 HOUR ELSE order_ts END"))
    if left_in != DISCOUNTS:
        fixes = corrections.dropDuplicates(LINE_KEY).select(*LINE_KEY, "correct_discount_ghs")
        orders = (orders.join(F.broadcast(fixes), LINE_KEY, "left")
                  .withColumn("discount_ghs", F.coalesce("correct_discount_ghs", "discount_ghs")))
    return orders


def in_promotion(frame: DataFrame, promotions: DataFrame, time_column: str) -> DataFrame:
    """Keep rows inside a promotion's window and category, as the analyst's script does."""
    return frame.join(F.broadcast(promotions), F.expr(
        f"{time_column} >= starts_at_local AND {time_column} < ends_at_local"
        " AND (promotion_category = 'ALL' OR promotion_category = category)"))


def order_totals(orders: DataFrame, promotions: DataFrame) -> DataFrame:
    return (in_promotion(orders.filter("status <> 'cancelled'"), promotions, "order_ts")
            .groupBy("promotion")
            .agg(F.count_distinct("order_id").alias("orders"),
                 F.sum(F.expr("quantity * unit_price_ghs - discount_ghs")).alias("revenue_ghs")))


def event_totals(events: DataFrame, left_in: str) -> DataFrame:
    """Count views, cart adds and purchases from events already inside a window."""
    if left_in != RESENT_EVENTS:
        events = events.dropDuplicates(["platform", "event_id"])
    view_names, cart_names = ["page_view", "view"], ["cart_add", "add_to_cart"]
    if left_in == NEW_NAMES:
        view_names, cart_names = ["page_view"], ["cart_add"]
    return (events.groupBy("promotion")
            .agg(F.count_if(F.col("event_type").isin(view_names)).alias("views"),
                 F.count_if(F.col("event_type").isin(cart_names)).alias("cart_adds"),
                 F.count_if(F.col("event_type") == "purchase").alias("purchases")))


def show_effect(title: str, clean: DataFrame, faulty: DataFrame, measures: list[str]) -> None:
    """Compare one faulty version with the clean one, over all promotions and at worst."""
    both = (clean.alias("clean").join(faulty.alias("faulty"), "promotion", "full_outer"))
    summaries = []
    for measure in measures:
        right, wrong = (F.coalesce(F.col(f"{side}.{measure}"), F.lit(0)).cast("double")
                        for side in ("clean", "faulty"))
        change = F.round(100 * (wrong - right) / F.nullif(right, F.lit(0.0)), 1)
        summaries.append(both.agg(
            F.lit(measure).alias("measure"),
            F.round(F.sum(right), 2).cast("decimal(18,2)").alias("correct_total"),
            F.round(F.sum(wrong), 2).cast("decimal(18,2)").alias("compared_total"),
            F.count_if(F.abs(wrong - right) > 0.005).alias("promotions_changed"),
            F.max_by("promotion", F.abs(change)).alias("worst_promotion"),
            F.max_by(change, F.abs(change)).alias("worst_change_pct")))
    result = summaries[0]
    for summary in summaries[1:]:
        result = result.unionByName(summary)
    show(title, result)


def platform_events(spark: SparkSession, data: Path) -> DataFrame:
    columns = ["event_id", "event_type", "product_id", "event_ts", "order_id"]
    old = (sources.read_old_platform_events(spark, data).select(*columns)
           .withColumn("platform", F.lit("old")))
    new = (sources.read_new_platform_events(spark, data).select(*columns)
           .withColumn("event_ts", F.col("event_ts").cast("timestamp_ntz"))
           .withColumn("platform", F.lit("new")))
    return old.unionByName(new)


def main() -> int:
    data = parse_data_folder(__doc__)
    spark = start_session("measure_effects", data)
    categories = F.broadcast(sources.read_products(spark, data).select("product_id", "category"))
    promotions = sources.read_promotions(spark, data).select(
        F.col("promo_code").alias("promotion"), F.col("category").alias("promotion_category"),
        "starts_at_local", "ends_at_local")
    corrections = sources.read_corrections(spark, data)
    raw_orders = sources.read_orders(spark, data).join(categories, "product_id")

    clean = clean_orders(raw_orders, corrections, NOTHING)
    clean_totals = order_totals(clean, promotions).cache()
    for problem in (REPEATED_EXPORT, CLOCK, DISCOUNTS):
        faulty = clean_orders(raw_orders, corrections, problem)
        show_effect(f"Left in: {problem}", clean_totals, order_totals(faulty, promotions),
                    ["orders", "revenue_ghs"])
    customer = F.regexp_extract("customer_id", "([1-9][0-9]*)$", 1)
    show_effect("Choice: leave out the wholesale customer", clean_totals,
                order_totals(clean.filter(customer != WHOLESALE_CUSTOMER), promotions),
                ["orders", "revenue_ghs"])
    show_effect("Choice: leave out pending orders", clean_totals,
                order_totals(clean.filter("status <> 'pending'"), promotions),
                ["orders", "revenue_ghs"])
    show_effect("Choice: leave out returned orders", clean_totals,
                order_totals(clean.filter("status <> 'returned'"), promotions),
                ["orders", "revenue_ghs"])

    window_events = in_promotion(platform_events(spark, data).join(categories, "product_id"),
                                 promotions, "event_ts").cache()
    clean_events = event_totals(window_events, NOTHING).cache()
    for problem in (NEW_NAMES, RESENT_EVENTS):
        show_effect(f"Left in: {problem}", clean_events, event_totals(window_events, problem),
                    ["views", "cart_adds", "purchases"])
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
