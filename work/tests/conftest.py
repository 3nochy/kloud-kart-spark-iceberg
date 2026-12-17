import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[2]").appName("tests")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", 2)
               .config("spark.ui.enabled", False)
               .config("spark.eventLog.enabled", False)
               .config("spark.sql.catalog.lake.warehouse",
                       str(tmp_path_factory.mktemp("warehouse")))
               .getOrCreate())
    yield session
    session.stop()


@pytest.fixture(scope="session")
def products(spark):
    return spark.createDataFrame(
        [(1, "Fashion", "100.00"), (2, "Groceries", "10.00")],
        "product_id INT, category STRING, list_price_ghs STRING",
    ).selectExpr("product_id", "category", "CAST(list_price_ghs AS DECIMAL(12, 2)) list_price_ghs")
