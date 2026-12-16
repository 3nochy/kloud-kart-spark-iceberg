"""Profile the raw shopper events of both platforms, and check them against orders."""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from reporting import parse_data_folder, show, start_session

from kloudkart import sources

HISTORY_START = "2024-10-01"
HISTORY_END = "2026-09-30"
PESEWAS_PER_CEDI = 100
SECONDS_PER_HOUR = 3600
SHARED_COLUMNS = ["event_id", "session_id", "customer_id", "product_id", "event_type",
                  "event_ts", "price_ghs", "device", "city", "referrer", "order_id"]


def combine_platforms(old_events: DataFrame, new_events: DataFrame) -> DataFrame:
    """Put both platforms side by side without cleaning anything.

    arrived_on is the folder date: a day on the new platform, and the first of
    the month on the old one, whose folders are monthly.
    """
    old = (old_events
           .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
           .select(F.lit("old").alias("platform"),
                   F.make_date("year", "month", F.lit(1)).alias("arrived_on"),
                   *SHARED_COLUMNS))
    new = (new_events
           .withColumn("price_ghs", (F.col("price_pesewas") / PESEWAS_PER_CEDI).cast("double"))
           .select(F.lit("new").alias("platform"),
                   F.col("ingest_date").alias("arrived_on"), *SHARED_COLUMNS))
    return old.unionByName(new)


def profile_values(events: DataFrame, products: DataFrame) -> None:
    missing = [F.count_if(F.col(name).isNull()).alias(f"no_{name}")
               for name in SHARED_COLUMNS]
    show("Events and missing values by platform",
         events.groupBy("platform")
         .agg(F.count("*").alias("events"), F.min("event_ts").alias("first_event"),
              F.max("event_ts").alias("last_event"), *missing,
              F.count_if(F.col("customer_id") == 0).alias("customer_id_zero")))
    show("Event types by platform",
         events.groupBy("platform", "event_type")
         .agg(F.count("*").alias("events"),
              F.count_if(F.col("product_id").isNull()).alias("no_product"),
              F.count_if(F.col("price_ghs").isNull()).alias("no_price"),
              F.count_if(F.col("order_id").isNotNull()).alias("with_order"))
         .orderBy("platform", F.desc("events")))
    show("Devices by platform",
         events.groupBy("device").pivot("platform", ["old", "new"]).count())
    price_ratio = F.col("price_ghs") / F.col("list_price_ghs").cast("double")
    show("Event price divided by catalogue price (1.0 = full price)",
         events.join(F.broadcast(products), "product_id")
         .filter("price_ghs IS NOT NULL AND list_price_ghs > 0")
         .groupBy("platform")
         .agg(F.min(price_ratio).alias("lowest"),
              F.percentile_approx(price_ratio, [0.01, 0.5, 0.99]).alias("p01_p50_p99"),
              F.max(price_ratio).alias("highest")))


def profile_repeats(events: DataFrame) -> None:
    row_hash = F.xxhash64(*SHARED_COLUMNS)
    show("Event ids present more than once (changed = the copies are not identical)",
         events.groupBy("platform", "event_id")
         .agg(F.count("*").alias("copies"), F.min("arrived_on").alias("first_arrival"),
              F.max("arrived_on").alias("last_arrival"),
              (F.min(row_hash) != F.max(row_hash)).alias("changed"))
         .filter("copies > 1")
         .groupBy("platform", "copies", "last_arrival", "changed")
         .agg(F.count("*").alias("event_ids"), F.min("first_arrival"), F.max("first_arrival"))
         .orderBy("last_arrival"))


def profile_calendar(spark: SparkSession, events: DataFrame) -> None:
    event_day = F.to_date("event_ts").alias("day")
    daily = events.groupBy(event_day).agg(F.count("*").alias("events"))
    calendar = spark.sql(f"SELECT explode(sequence(DATE'{HISTORY_START}',"
                         f" DATE'{HISTORY_END}')) AS day")
    show("Days of the history with no events at all",
         calendar.join(daily, "day", "left_anti").orderBy("day"))
    show("Events dated outside the history",
         daily.filter(~F.col("day").between(HISTORY_START, HISTORY_END)).orderBy("day"))
    show("New platform: days between an event and its arrival",
         events.filter("platform = 'new'")
         .groupBy(F.datediff("arrived_on", "event_ts").alias("days_late"))
         .agg(F.count("*").alias("events"), F.min("arrived_on"), F.max("arrived_on"))
         .orderBy("days_late"))
    show("Old platform: months between an event and its arrival",
         events.filter("platform = 'old'")
         .groupBy(F.months_between("arrived_on", F.trunc("event_ts", "month"))
                  .cast("int").alias("months_late"))
         .agg(F.count("*").alias("events")).orderBy("months_late"))


def compare_with_orders(events: DataFrame, orders: DataFrame) -> None:
    purchases = (events.filter("order_id IS NOT NULL").groupBy("order_id")
                 .agg(F.min("event_ts").alias("purchase_ts")))
    placed = (orders.groupBy("order_id")
              .agg(F.min("order_ts").cast("timestamp").alias("order_ts"),
                   F.min("channel").alias("channel")))
    compared = purchases.join(placed, "order_id", "full_outer")
    seconds_apart = F.col("order_ts").cast("long") - F.col("purchase_ts").cast("long")
    hours_apart = F.round(seconds_apart / SECONDS_PER_HOUR).cast("int").alias("hours_apart")
    show("App orders by purchase month and hours between event and order record",
         compared.filter("channel = 'app'")
         .groupBy(F.date_format("purchase_ts", "yyyy-MM").alias("purchase_month"), hours_apart)
         .agg(F.count("*").alias("orders"), F.min("purchase_ts").alias("first_purchase"),
              F.max("purchase_ts").alias("last_purchase"))
         .orderBy("purchase_month", "hours_apart"))
    show("Hours between the purchase event and the order record, by channel",
         compared.groupBy("channel",
                          hours_apart,
                          F.col("purchase_ts").isNotNull().alias("has_event"),
                          F.col("order_ts").isNotNull().alias("has_order"))
         .agg(F.count("*").alias("orders"), F.min("purchase_ts").alias("first_purchase"),
              F.max("purchase_ts").alias("last_purchase"))
         .orderBy("channel", "hours_apart"))


def profile_concentration(events: DataFrame) -> None:
    for column in ("product_id", "customer_id", "session_id"):
        show(f"Most frequent {column} values",
             events.groupBy(column).agg(F.count("*").alias("events"))
             .orderBy(F.desc("events")).limit(5))


def main() -> int:
    data = parse_data_folder(__doc__)
    spark = start_session("profile_events", data)
    events = combine_platforms(sources.read_old_platform_events(spark, data),
                               sources.read_new_platform_events(spark, data))
    profile_values(events, sources.read_products(spark, data))
    profile_calendar(spark, events)
    profile_concentration(events)
    compare_with_orders(events, sources.read_orders(spark, data))
    profile_repeats(events)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
