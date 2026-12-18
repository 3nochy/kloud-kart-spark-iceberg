"""Compare each promotion with the same hours on ordinary days around it."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# ADR-002 explains these choices and what changes when they do.
COMPARISON_WEEKS = 4
HISTORY_START, HISTORY_END = "2024-10-01", "2026-10-01"
# Almost no activity was recorded while the storefront changed platform (F-08).
EMPTY_DAYS = ("2025-07-12", "2025-07-13")
WHOLESALE_CUSTOMER = 100001

EVENT_MEASURES = {
    "views": "event_type = 'page_view'",
    "cart_adds": "event_type = 'cart_add'",
    "purchases": "event_type = 'purchase'",
}
ORDER_MEASURES = ["orders", "revenue_ghs", "retail_orders", "retail_revenue_ghs",
                  "retail_discount_ghs"]
COMPARED_MEASURES = [*EVENT_MEASURES, *ORDER_MEASURES]
WINDOW = ["promo_code", "window_start"]


def promotion_windows(promotions: DataFrame) -> DataFrame:
    return promotions.select(
        "promo_code", "category", F.lit(True).alias("is_promotion"),
        F.col("starts_at_local").alias("window_start"),
        F.col("ends_at_local").alias("window_end"))


def ordinary_windows(promotions: DataFrame, weeks: int = COMPARISON_WEEKS) -> DataFrame:
    """The same weekday and hours in the weeks around each promotion.

    Leaves out windows that overlap any promotion, touch an almost empty day, or
    fall outside the history.
    """
    running = promotion_windows(promotions)
    shifted = (running
               .withColumn("week", F.explode(F.expr(f"sequence(-{weeks}, {weeks})")))
               .filter("week <> 0")
               .withColumn("window_start", F.expr("window_start + make_dt_interval(7 * week)"))
               .withColumn("window_end", F.expr("window_end + make_dt_interval(7 * week)"))
               .withColumn("is_promotion", F.lit(False)).drop("week"))
    inside_history = shifted.filter(
        (F.col("window_start") >= F.lit(HISTORY_START).cast("timestamp_ntz"))
        & (F.col("window_end") <= F.lit(HISTORY_END).cast("timestamp_ntz"))
        & ~F.to_date("window_start").isin([F.lit(day).cast("date") for day in EMPTY_DAYS]))
    other = running.select(F.col("window_start").alias("other_start"),
                           F.col("window_end").alias("other_end"))
    return inside_history.join(F.broadcast(other), F.expr(
        "window_start < other_end AND other_start < window_end"), "left_anti")


def rows_in_windows(rows: DataFrame, windows: DataFrame, time: str) -> DataFrame:
    """Match rows to every window they fall in, for the window's category.

    Matching on the hour first lets Spark look windows up instead of comparing
    every row with every window.
    """
    hourly = (windows.withColumnRenamed("category", "promo_category")
              .withColumn("hour", F.explode(F.expr(
                  "sequence(date_trunc('HOUR', window_start),"
                  " window_end - INTERVAL 1 SECOND, INTERVAL 1 HOUR)"))))
    return (rows.withColumn("hour", F.expr(f"date_trunc('HOUR', {time})"))
            .join(F.broadcast(hourly), "hour")
            .filter(f"{time} >= window_start AND {time} < window_end"
                    " AND (promo_category = 'ALL' OR promo_category = category)"))


def count_events(events: DataFrame, windows: DataFrame) -> DataFrame:
    matched = rows_in_windows(events.select("event_type", "event_ts", "category"),
                              windows, "event_ts")
    return matched.groupBy(WINDOW).agg(
        *[F.count_if(F.expr(condition)).alias(name)
          for name, condition in EVENT_MEASURES.items()])


def total_orders(order_lines: DataFrame, windows: DataFrame) -> DataFrame:
    """Orders and revenue of every line that was not cancelled, with and without wholesale."""
    # Lines carry the promo code a shopper used. It is left behind here, because a
    # window also counts orders placed without the code.
    sold = order_lines.filter("status <> 'cancelled'").select(
        "order_id", "order_ts", "category", "status", "customer_id", "revenue_ghs",
        "discount_ghs")
    matched = rows_in_windows(sold, windows, "order_ts")
    retail = F.col("customer_id") != WHOLESALE_CUSTOMER
    return matched.groupBy(WINDOW).agg(
        F.count_distinct("order_id").alias("orders"),
        F.sum("revenue_ghs").alias("revenue_ghs"),
        F.count_distinct(F.when(retail, F.col("order_id"))).alias("retail_orders"),
        F.sum(F.when(retail, F.col("revenue_ghs"))).alias("retail_revenue_ghs"),
        F.sum(F.when(retail, F.col("discount_ghs"))).alias("retail_discount_ghs"),
        F.sum("discount_ghs").alias("discount_given_ghs"),
        F.sum(F.when(F.col("status") == "pending", F.col("revenue_ghs")))
        .alias("pending_revenue_ghs"))


def measure_windows(events: DataFrame, order_lines: DataFrame, windows: DataFrame) -> DataFrame:
    """Add the totals to every window. A window without activity counts as zero."""
    return (windows.join(count_events(events, windows), WINDOW, "left")
            .join(total_orders(order_lines, windows), WINDOW, "left")
            .fillna(0, [*COMPARED_MEASURES, "discount_given_ghs", "pending_revenue_ghs"]))


def typical(measure: str) -> Column:
    """The middle ordinary day, which one exceptional order cannot move far."""
    return F.median(measure).cast("decimal(16, 2)").alias(f"ordinary_{measure}")


def lift_columns(measure: str) -> list[Column]:
    during, ordinary = F.col(measure), F.col(f"ordinary_{measure}")
    lift = (during - ordinary).cast("decimal(16, 2)")
    percent = F.round(100 * lift / F.nullif(ordinary, F.lit(0)), 1).cast("decimal(10, 1)")
    total = during.cast("decimal(16, 2)") if measure.endswith("_ghs") else during
    return [total.alias(measure), ordinary, lift.alias(f"{measure}_lift"),
            percent.alias(f"{measure}_lift_pct")]


def break_even_margin() -> Column:
    """The lowest margin at which the extra sales paid for the extra discount (improvement.md).

    Margin is profit as a share of the list price, which is what lines are sold at
    before discount. With margin m, the promotion's extra profit is m times its extra
    sales before discount, less its extra discount. Empty when it brought no extra
    sales, because then no margin is high enough.
    """
    extra_discount = F.col("retail_discount_ghs_lift")
    extra_sales = F.col("retail_revenue_ghs_lift") + extra_discount
    return (F.when(extra_sales > 0, F.round(100 * extra_discount / extra_sales, 1))
            .cast("decimal(10, 1)").alias("break_even_margin_pct"))


def compare_with_ordinary_days(measured: DataFrame, promotions: DataFrame) -> DataFrame:
    """One row per promotion: its own totals, the typical ordinary day's, and the lift."""
    ordinary = (measured.filter("NOT is_promotion").groupBy("promo_code")
                .agg(F.sort_array(F.collect_list(F.to_date("window_start")))
                     .alias("comparison_days"),
                     *[typical(measure) for measure in COMPARED_MEASURES]))
    during = measured.filter("is_promotion").drop("category", "is_promotion", "window_start",
                                                  "window_end")
    lifts = [column for measure in COMPARED_MEASURES for column in lift_columns(measure)]
    return (promotions.join(during, "promo_code").join(ordinary, "promo_code", "left")
            .select("promo_code", "promo_name", "category", "discount_pct", "starts_at_local",
                    "ends_at_local", "comparison_days", *lifts,
                    F.col("discount_given_ghs").cast("decimal(16, 2)")
                    .alias("discount_given_ghs"),
                    F.col("pending_revenue_ghs").cast("decimal(16, 2)")
                    .alias("pending_revenue_ghs"))
            .select("*", break_even_margin()))
