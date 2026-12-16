"""Profile the raw order lines, promotion calendar and Finance's corrections."""

import sys

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from reporting import parse_data_folder, show, start_session

from kloudkart import sources

LINE_KEY = ["order_id", "line_no"]
COMPARED_COLUMNS = ["product_id", "quantity", "unit_price_ghs", "discount_ghs",
                    "promo_code", "order_ts", "channel", "city", "status"]
LARGEST_CUSTOMER = "100001"
GROSS_GHS = "quantity * unit_price_ghs"


def differs_between_copies(name: str) -> Column:
    """True when copies of one line disagree on a column; a missing value counts as one."""
    value = F.coalesce(F.col(name).cast("string"), F.lit(""))
    return (F.min(value) != F.max(value)).alias(f"{name}_changed")


def profile_exports(orders: DataFrame) -> None:
    show("Orders by export: an export should hold one month, once",
         orders.groupBy("export_date")
         .agg(F.count("*").alias("lines"), F.count_distinct("order_id").alias("orders"),
              F.min("order_ts").alias("first_order"), F.max("order_ts").alias("last_order"),
              F.count_if(F.col("status") == "pending").alias("pending_lines"))
         .orderBy("export_date"))


def profile_repeats(orders: DataFrame) -> None:
    changes = [F.count_if(F.col(f"{name}_changed")).alias(f"{name}_changed")
               for name in COMPARED_COLUMNS]
    repeated = (orders.groupBy(LINE_KEY)
                .agg(F.count("*").alias("copies"),
                     F.min("export_date").alias("first_export"),
                     F.max("export_date").alias("last_export"),
                     *[differs_between_copies(name) for name in COMPARED_COLUMNS])
                .filter("copies > 1"))
    show("Order lines present more than once, and what differs between copies",
         repeated.groupBy("copies", "first_export", "last_export")
         .agg(F.count("*").alias("line_keys"), *changes))


def profile_pending_outcomes(orders: DataFrame) -> None:
    """The repeated export shows what its first copy's pending lines turned into."""
    show("Final status of lines that were pending in the first copy of a repeated export",
         orders.groupBy(LINE_KEY)
         .agg(F.count("*").alias("copies"),
              F.min_by("status", "exported_at").alias("first_status"),
              F.max_by("status", "exported_at").alias("final_status"))
         .filter("copies > 1").groupBy("first_status", "final_status").count()
         .orderBy("first_status", "final_status"))
    show("Days between order and export, for lines still pending",
         orders.groupBy(F.datediff("export_date", "order_ts").alias("days_before_export"))
         .agg(F.count("*").alias("lines"),
              F.count_if(F.col("status") == "pending").alias("pending_lines"))
         .orderBy("days_before_export").limit(10))


def profile_values(orders: DataFrame, products: DataFrame) -> None:
    show("Missing values in order lines",
         orders.select([F.count_if(F.col(name).isNull()).alias(name)
                        for name in orders.columns]))
    for column in ("status", "channel", "city"):
        show(f"Order lines by {column}", orders.groupBy(column).count().orderBy(F.desc("count")))
    show("Order line amounts",
         orders.agg(F.min("quantity"), F.max("quantity"),
                    F.percentile_approx("quantity", [0.5, 0.99, 0.999])
                    .alias("quantity_p50_p99_p999"),
                    F.min("unit_price_ghs"), F.max("unit_price_ghs"), F.min("discount_ghs"),
                    F.count_if(F.col("unit_price_ghs") == 0).alias("zero_price_lines"),
                    F.count_if(F.expr(f"discount_ghs > {GROSS_GHS}"))
                    .alias("discount_above_gross")))
    show("Zero-priced lines by promo code",
         orders.filter("unit_price_ghs = 0").groupBy("promo_code")
         .agg(F.count("*").alias("lines"), F.max("quantity").alias("largest_quantity")))
    show("Order lines whose product is not in the catalogue",
         orders.join(products, "product_id", "left_anti").agg(F.count("*").alias("lines")))
    show("customer_id formats (9 = digit, A = letter)",
         orders.groupBy(F.regexp_replace(F.regexp_replace("customer_id", "[A-Za-z]", "A"),
                                         "[0-9]+", "9").alias("format"))
         .agg(F.count("*").alias("lines"), F.min("export_date"), F.max("export_date")))
    show("Customers with the most order lines",
         orders.groupBy(F.regexp_extract("customer_id", "([1-9][0-9]*)$", 1).alias("customer"))
         .agg(F.count("*").alias("lines"), F.count_distinct("order_id").alias("orders"),
              F.round(F.avg("quantity"), 1).alias("average_quantity"),
              F.sum(F.expr(f"{GROSS_GHS} - discount_ghs")).alias("revenue_ghs"))
         .orderBy(F.desc("lines")).limit(5))


def profile_largest_customer(orders: DataFrame) -> None:
    """Compare the largest buyer with everyone else, to judge whether it is an error."""
    is_largest = (F.regexp_extract("customer_id", "([1-9][0-9]*)$", 1)
                  == LARGEST_CUSTOMER).alias("is_customer_100001")
    show("Customer 100001 compared with all other customers",
         orders.groupBy(is_largest)
         .agg(F.count("*").alias("lines"), F.min("quantity"), F.max("quantity"),
              F.count_distinct("product_id").alias("products"),
              F.count_distinct(F.to_date("order_ts")).alias("days_active"),
              F.round(F.avg((F.col("status") == "cancelled").cast("int")), 4)
              .alias("cancelled_share"),
              F.sum(F.expr(f"{GROSS_GHS} - discount_ghs")).alias("revenue_ghs")))


def profile_promotions(orders: DataFrame, promotions: DataFrame) -> None:
    hours = F.expr("timestampdiff(MINUTE, starts_at_local, ends_at_local) / 60")
    show("Promotions by length and category",
         promotions.groupBy(hours.alias("hours"), "category")
         .agg(F.count("*").alias("promotions")).orderBy("hours", "category"))
    first, second = promotions.alias("a"), promotions.alias("b")
    show("Promotions whose windows overlap",
         first.join(second, F.expr("a.promo_code < b.promo_code"
                                   " AND a.starts_at_local < b.ends_at_local"
                                   " AND b.starts_at_local < a.ends_at_local"))
         .select("a.promo_code", "b.promo_code", "a.starts_at_local", "b.starts_at_local"))
    show("Promo codes on order lines that are not in the calendar",
         orders.filter("promo_code IS NOT NULL").join(promotions, "promo_code", "left_anti")
         .groupBy("promo_code").count())
    in_window = F.expr("order_ts >= starts_at_local AND order_ts < ends_at_local")
    show("Is an order with a promo code recorded inside that promotion's window?",
         orders.join(F.broadcast(promotions.select("promo_code", "starts_at_local",
                                                   "ends_at_local")), "promo_code")
         .groupBy("channel", in_window.alias("inside_window"))
         .agg(F.count("*").alias("lines"), F.min("order_ts").alias("first_order"),
              F.max("order_ts").alias("last_order"))
         .orderBy("channel", "inside_window"))


def profile_corrections(orders: DataFrame, corrections: DataFrame) -> None:
    show("Corrections listed more than once",
         corrections.groupBy(LINE_KEY)
         .agg(F.count("*").alias("copies"),
              F.count_distinct("correct_discount_ghs").alias("different_amounts"))
         .filter("copies > 1"))
    latest_lines = (orders.groupBy(LINE_KEY)
                    .agg(F.max_by("discount_ghs", "exported_at").alias("recorded_discount_ghs"),
                         F.max_by("channel", "exported_at").alias("channel"),
                         F.max_by("order_ts", "exported_at").alias("order_ts")))
    show("Corrections matched to order lines (exact repeats counted once)",
         corrections.dropDuplicates().join(latest_lines, LINE_KEY, "left")
         .groupBy("reason", F.col("channel").isNotNull().alias("line_exists"), "channel",
                  F.to_date("order_ts").alias("order_day"))
         .agg(F.count("*").alias("corrections"),
              F.sum("recorded_discount_ghs").alias("recorded_discount_ghs"),
              F.sum("correct_discount_ghs").alias("correct_discount_ghs")))


def main() -> int:
    data = parse_data_folder(__doc__)
    spark = start_session("profile_orders", data)
    orders = sources.read_orders(spark, data)
    promotions = sources.read_promotions(spark, data)
    profile_exports(orders)
    profile_repeats(orders)
    profile_pending_outcomes(orders)
    profile_values(orders, sources.read_products(spark, data))
    profile_largest_customer(orders)
    profile_promotions(orders, promotions)
    profile_corrections(orders, sources.read_corrections(spark, data))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
