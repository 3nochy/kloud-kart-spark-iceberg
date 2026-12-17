"""Challenge the promotion results: other comparison rules, and shifted purchases.

    spark-submit challenge_lift.py

All figures leave out the wholesale customer. Reads the curated tables only.
"""

import sys
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import promotions
from kloudkart.tables import ORDER_LINES, PROMOTIONS, Lake

WEEKS_TRIED = (2, 4, 6)
DAYS_AROUND = 3


def lift_by_rule(order_lines: DataFrame, calendar: DataFrame) -> DataFrame:
    """Total lift of the flash sales and of Black Friday, under each comparison rule."""
    widest = (promotions.promotion_windows(calendar)
              .unionByName(promotions.ordinary_windows(calendar, max(WEEKS_TRIED))))
    totals = (widest.join(promotions.total_orders(order_lines, widest),
                          promotions.WINDOW, "left")
              .fillna(0, ["retail_revenue_ghs"])).cache()
    during = (totals.filter("is_promotion")
              .select("promo_code", "category", F.col("window_start").alias("sale_start"),
                      F.col("retail_revenue_ghs").alias("during")))
    ordinary = totals.filter("NOT is_promotion").select(
        "promo_code", "window_start", "retail_revenue_ghs").join(during, "promo_code")
    results = None
    for weeks in WEEKS_TRIED:
        near = ordinary.filter(
            F.abs(F.datediff("window_start", "sale_start")) <= 7 * weeks)
        for name, middle in (("median", F.median), ("average", F.avg)):
            per_sale = (near.groupBy("promo_code", "category", "during")
                        .agg(middle("retail_revenue_ghs").alias("ordinary")))
            summary = (per_sale.groupBy(
                F.when(F.col("category") == "ALL", "Black Friday").otherwise("flash sales")
                .alias("kind"))
                .agg(F.count("*").alias("promotions"),
                     F.count_if(F.col("during") > F.col("ordinary")).alias("with_lift"),
                     F.round(F.sum(F.col("during") - F.col("ordinary")) / 1e6, 1)
                     .alias("lift_million_ghs"))
                .select("kind", F.lit(weeks).alias("weeks_each_side"),
                        F.lit(name).alias("ordinary_day"), "promotions", "with_lift",
                        "lift_million_ghs"))
            results = summary if results is None else results.unionByName(summary)
    return results.orderBy("kind", "weeks_each_side", "ordinary_day")


def days_around_sales(spark: SparkSession, lake: Lake) -> DataFrame:
    """Orders outside sale hours on the days around each flash sale, against ordinary weeks.

    If shoppers only moved their purchases into the sale, these days would fall short.
    The sale's hours of the day are left out of every day compared, so that the sale
    day is not measured over fewer hours than the ordinary days.
    """
    return spark.sql(f"""
        WITH outside_sales AS (
            SELECT line.category, to_date(line.order_ts) AS day, hour(line.order_ts) AS hour,
                   count(DISTINCT line.order_id) AS orders
            FROM {lake.name(ORDER_LINES)} AS line
            LEFT ANTI JOIN {lake.name(PROMOTIONS)} AS promo
              ON line.order_ts >= promo.starts_at_local AND line.order_ts < promo.ends_at_local
            WHERE line.status <> 'cancelled' AND line.customer_id <> {promotions.WHOLESALE_CUSTOMER}
            GROUP BY line.category, to_date(line.order_ts), hour(line.order_ts)
        ),
        nearby AS (
            SELECT promo_code, category, offset_days,
                   date_add(to_date(starts_at_local), offset_days) AS day,
                   hour(starts_at_local) AS sale_from,
                   hour(ends_at_local - INTERVAL 1 SECOND) AS sale_to
            FROM {lake.name(PROMOTIONS)}
            LATERAL VIEW explode(sequence(-{DAYS_AROUND}, {DAYS_AROUND})) AS offset_days
            WHERE category <> 'ALL'
        ),
        daily AS (
            SELECT nearby.promo_code, nearby.offset_days,
                   datediff(outside.day, nearby.day) AS days_apart,
                   sum(outside.orders) AS orders
            FROM nearby
            JOIN outside_sales AS outside
              ON outside.category = nearby.category
             AND abs(datediff(outside.day, nearby.day)) IN (0, 7, 14, 21, 28)
             AND outside.hour NOT BETWEEN nearby.sale_from AND nearby.sale_to
            GROUP BY nearby.promo_code, nearby.offset_days, outside.day, nearby.day
        ),
        compared AS (
            SELECT promo_code, offset_days,
                   max(orders) FILTER (WHERE days_apart = 0) AS orders,
                   median(orders) FILTER (WHERE days_apart <> 0) AS usual_orders
            FROM daily GROUP BY promo_code, offset_days
            HAVING orders IS NOT NULL
        )
        SELECT offset_days AS days_from_sale, count(*) AS sales, sum(orders) AS orders,
               round(sum(usual_orders)) AS usual_orders,
               round(100 * (sum(orders) / sum(usual_orders) - 1), 1) AS difference_pct
        FROM compared GROUP BY offset_days ORDER BY offset_days""")


def main() -> int:
    spark = (SparkSession.builder.appName("challenge_lift")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    lake = Lake(spark, "curated")
    print(f"challenge_lift, {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC")
    print("\n== Lift without the wholesale customer, under different comparison rules")
    lift_by_rule(lake.read(ORDER_LINES), lake.read(PROMOTIONS)).show(20, truncate=False)
    print("== Orders outside sale hours on the days around the flash sales")
    days_around_sales(spark, lake).show(20, truncate=False)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
