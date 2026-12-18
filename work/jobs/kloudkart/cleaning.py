"""The cleaning rules, shared by the full rebuild and the one-month job.

Each rule names the finding in data_findings.md that it answers. All times are
Ghana time, which is the same as UTC all year.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

LINE_KEY = ["order_id", "line_no"]
EVENT_TYPES = ("page_view", "search", "cart_add", "wishlist", "purchase")

EVENT_COLUMNS = ["event_id", "session_id", "customer_id", "product_id", "category",
                 "event_type", "event_ts", "price_ghs", "device", "city", "referrer",
                 "order_id", "app_version", "platform"]
ORDER_COLUMNS = ["order_id", "line_no", "customer_id", "product_id", "category", "quantity",
                 "unit_price_ghs", "discount_ghs", "correction_reason", "revenue_ghs",
                 "promo_code", "order_ts", "recorded_order_ts", "channel", "city", "status",
                 "export_date"]

# App orders placed from 1 March 2025 to 30 April 2026 were recorded an hour late
# (F-01). The last affected export separates them from genuine orders placed just
# after midnight on 1 May 2026, which came in the next export.
APP_CLOCK_AHEAD = """
    channel = 'app'
    AND recorded_order_ts >= TIMESTAMP_NTZ'2025-03-01 01:00:00'
    AND export_date <= DATE'2026-05-02'
"""
# Events are cleaned and stored in slices of about ten days, three to a month.
# Each slice is one task and one file, small enough to sort in memory.
SLICES_PER_MONTH = 3
# The history touches 26 calendar months. A longer one still works: tasks then
# take more than one slice each.
EVENT_TASKS = 26 * SLICES_PER_MONTH
SLICE_OF_EVENT = f"""
    CAST(coalesce((year(event_ts) * 12 + month(event_ts)) * {SLICES_PER_MONTH}
                  + least((day(event_ts) - 1) * {SLICES_PER_MONTH} div 30,
                          {SLICES_PER_MONTH - 1}), 0) AS INT)
"""
REVENUE_GHS = "CAST(quantity * unit_price_ghs - discount_ghs AS DECIMAL(14, 2))"


def combine_events(old_events: DataFrame, new_events: DataFrame) -> DataFrame:
    """Bring both platforms to one set of names, units and types (F-03, F-10, F-11)."""
    old = old_events.select(
        "*", F.lit(None).cast("string").alias("app_version"), F.lit("old").alias("platform"),
    ).withColumn("price_ghs", F.col("price_ghs").cast("decimal(12, 2)"))
    new = (new_events
           .withColumn("price_ghs",
                       F.expr("CAST(price_pesewas * 0.01BD AS DECIMAL(12, 2))"))
           .withColumn("event_ts", F.col("event_ts").cast("timestamp_ntz"))
           .withColumn("customer_id", F.expr("nullif(customer_id, 0)"))
           .withColumn("event_type", F.expr("""
               CASE event_type WHEN 'view' THEN 'page_view'
                               WHEN 'add_to_cart' THEN 'cart_add'
                               ELSE event_type END"""))
           .withColumn("platform", F.lit("new")))
    columns = [name for name in EVENT_COLUMNS if name != "category"]
    return old.select(columns).unionByName(new.select(columns))


def add_category(frame: DataFrame, products: DataFrame) -> DataFrame:
    """Copy each product's category in; searches have no product and stay empty."""
    categories = F.broadcast(products.select("product_id", "category"))
    return frame.join(categories, "product_id", "left")


def keep_one_copy(events: DataFrame) -> DataFrame:
    """Keep one row per event id, moving the data between tasks only once.

    Resent events are exact copies, so both copies fall in the same slice and
    category. A copy with a different time would survive here, and the
    reconciliation would stop the run. Each task's rows come out sorted by
    category, then time, so it can write one file at a time (ADR-006).
    """
    copies = (Window.partitionBy("slice", "category", "event_ts", "event_id")
              .orderBy("event_id"))
    return (events.withColumn("slice", F.expr(SLICE_OF_EVENT))
            .repartitionById(EVENT_TASKS, "slice")
            .withColumn("copy", F.row_number().over(copies))
            .filter("copy = 1").drop("copy", "slice"))


def clean_events(old_events: DataFrame, new_events: DataFrame,
                 products: DataFrame) -> DataFrame:
    """One row per event, whichever platform sent it and however often (F-07)."""
    events = add_category(combine_events(old_events, new_events), products)
    return keep_one_copy(events).select(EVENT_COLUMNS)


def keep_newest_copy(orders: DataFrame) -> DataFrame:
    """Keep the last exported copy of each order line, with its final status (F-02)."""
    newest_first = Window.partitionBy(*LINE_KEY).orderBy(F.desc("exported_at"))
    return (orders.withColumn("copy", F.row_number().over(newest_first))
            .filter("copy = 1").drop("copy"))


def correct_app_clock(orders: DataFrame) -> DataFrame:
    """Move late app orders back an hour, and keep the time as recorded (F-01)."""
    return (orders.withColumnRenamed("order_ts", "recorded_order_ts")
            .withColumn("order_ts", F.expr(f"""
                CASE WHEN {APP_CLOCK_AHEAD} THEN recorded_order_ts - INTERVAL 1 HOUR
                     ELSE recorded_order_ts END""")))


def clean_orders(orders: DataFrame, products: DataFrame) -> DataFrame:
    """One row per order line, before Finance's corrections."""
    # Ids look like 91123 in older exports and C0091123 in newer ones (F-12).
    # Anything else becomes empty, which the contract check then rejects.
    customer_number = F.expr(
        "CAST(nullif(regexp_extract(customer_id, '^C?([0-9]+)$', 1), '') AS BIGINT)")
    cleaned = (correct_app_clock(keep_newest_copy(orders))
               .withColumn("customer_id", customer_number)
               .withColumn("revenue_ghs", F.expr(REVENUE_GHS))
               # Finance's corrections fill this in; every other line keeps it empty.
               .withColumn("correction_reason", F.lit(None).cast("string")))
    return add_category(cleaned, products).select(ORDER_COLUMNS)


def split_corrections(corrections: DataFrame,
                      order_lines: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Separate corrections that match an order line from those that don't (F-06).

    Exact repeats are dropped. Two different amounts for one line are both kept,
    so the merge fails instead of picking one.
    """
    distinct = corrections.dropDuplicates()
    keys = order_lines.select(LINE_KEY)
    return (distinct.join(keys, LINE_KEY, "left_semi"),
            distinct.join(keys, LINE_KEY, "left_anti"))
