"""Readers for the raw exports. Every read uses an explicit schema."""

from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import schemas

# From this export on, the order system writes customer_id as text.
TEXT_CUSTOMER_EXPORTS_FROM = date(2025, 8, 2)


def read_old_platform_events(spark: SparkSession, data: Path) -> DataFrame:
    return (spark.read.schema(schemas.EVENTS_OLD_PLATFORM)
            .option("basePath", str(data / "clickstream"))
            .parquet(str(data / "clickstream" / "year=*" / "month=*")))


def read_new_platform_events(spark: SparkSession, data: Path) -> DataFrame:
    return (spark.read.schema(schemas.EVENTS_NEW_PLATFORM)
            .option("basePath", str(data / "clickstream"))
            .parquet(str(data / "clickstream" / "ingest_date=*")))


def export_date_of(folder: Path) -> date:
    """Read the date from a folder name such as export_date=2025-08-02."""
    return date.fromisoformat(folder.name.removeprefix("export_date="))


def read_orders(spark: SparkSession, data: Path) -> DataFrame:
    """Read all order exports, with customer_id as the text each export held."""
    folders = sorted((data / "orders").glob("export_date=*"))
    numeric = [str(folder) for folder in folders
               if export_date_of(folder) < TEXT_CUSTOMER_EXPORTS_FROM]
    text = [str(folder) for folder in folders
            if export_date_of(folder) >= TEXT_CUSTOMER_EXPORTS_FROM]
    reader = spark.read.option("basePath", str(data / "orders"))
    numeric_orders = (reader.schema(schemas.ORDERS_NUMERIC_CUSTOMER).parquet(*numeric)
                      .withColumn("customer_id", F.col("customer_id").cast("string")))
    text_orders = reader.schema(schemas.ORDERS_TEXT_CUSTOMER).parquet(*text)
    return numeric_orders.unionByName(text_orders)


def read_products(spark: SparkSession, data: Path) -> DataFrame:
    return (spark.read.schema(schemas.PRODUCTS)
            .parquet(str(data / "reference" / "products.parquet")))


def read_csv(spark: SparkSession, path: Path, schema: str) -> DataFrame:
    """Read a CSV strictly: wrong headers or unreadable values stop the job."""
    return (spark.read.schema(schema)
            .option("header", True)
            .option("enforceSchema", False)
            .option("mode", "FAILFAST")
            .option("timestampNTZFormat", "yyyy-MM-dd HH:mm")
            .csv(str(path)))


def read_promotions(spark: SparkSession, data: Path) -> DataFrame:
    return read_csv(spark, data / "reference" / "promotions.csv", schemas.PROMOTIONS)


def read_corrections(spark: SparkSession, data: Path) -> DataFrame:
    return read_csv(spark, data / "corrections" / "finance_corrections.csv",
                    schemas.CORRECTIONS)
