"""The curated Iceberg tables, and how a new version of one is drafted and published."""

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CATALOG = "lake"
DRAFT = "draft"
EVENTS, ORDER_LINES = "events", "order_lines"
PRODUCTS, PROMOTIONS = "products", "promotions"
PROMOTION_PERFORMANCE = "promotion_performance"
REJECTED_ROWS, RECONCILIATION, RUN_LOG = "rejected_rows", "reconciliation", "run_log"

# Events and order lines are stored by month, so one month can be replaced alone.
DEFINITIONS = {
    EVENTS: """(
        event_id STRING, session_id STRING, customer_id BIGINT, product_id INT,
        category STRING, event_type STRING, event_ts TIMESTAMP_NTZ,
        price_ghs DECIMAL(12, 2), device STRING, city STRING, referrer STRING,
        order_id STRING, app_version STRING, platform STRING
    ) USING iceberg PARTITIONED BY (months(event_ts))""",
    ORDER_LINES: """(
        order_id STRING, line_no INT, customer_id BIGINT, product_id INT,
        category STRING, quantity INT, unit_price_ghs DECIMAL(12, 2),
        discount_ghs DECIMAL(12, 2), revenue_ghs DECIMAL(14, 2), promo_code STRING,
        order_ts TIMESTAMP_NTZ, recorded_order_ts TIMESTAMP_NTZ, channel STRING,
        city STRING, status STRING, export_date DATE
    ) USING iceberg PARTITIONED BY (months(order_ts))""",
    PRODUCTS: """(
        product_id INT, product_name STRING, category STRING, subcategory STRING,
        brand STRING, list_price_ghs DECIMAL(12, 2), launched_on DATE
    ) USING iceberg""",
    PROMOTIONS: """(
        promo_code STRING, promo_name STRING, category STRING, hero_product_id INT,
        discount_pct INT, starts_at_local TIMESTAMP_NTZ, ends_at_local TIMESTAMP_NTZ
    ) USING iceberg""",
    PROMOTION_PERFORMANCE: """(
        promo_code STRING, promo_name STRING, category STRING, discount_pct INT,
        starts_at_local TIMESTAMP_NTZ, ends_at_local TIMESTAMP_NTZ,
        comparison_days ARRAY<DATE>,
        views BIGINT, ordinary_views DECIMAL(16, 2),
        views_lift DECIMAL(16, 2), views_lift_pct DECIMAL(10, 1),
        cart_adds BIGINT, ordinary_cart_adds DECIMAL(16, 2),
        cart_adds_lift DECIMAL(16, 2), cart_adds_lift_pct DECIMAL(10, 1),
        purchases BIGINT, ordinary_purchases DECIMAL(16, 2),
        purchases_lift DECIMAL(16, 2), purchases_lift_pct DECIMAL(10, 1),
        orders BIGINT, ordinary_orders DECIMAL(16, 2),
        orders_lift DECIMAL(16, 2), orders_lift_pct DECIMAL(10, 1),
        revenue_ghs DECIMAL(16, 2), ordinary_revenue_ghs DECIMAL(16, 2),
        revenue_ghs_lift DECIMAL(16, 2), revenue_ghs_lift_pct DECIMAL(10, 1),
        retail_orders BIGINT, ordinary_retail_orders DECIMAL(16, 2),
        retail_orders_lift DECIMAL(16, 2), retail_orders_lift_pct DECIMAL(10, 1),
        retail_revenue_ghs DECIMAL(16, 2), ordinary_retail_revenue_ghs DECIMAL(16, 2),
        retail_revenue_ghs_lift DECIMAL(16, 2), retail_revenue_ghs_lift_pct DECIMAL(10, 1),
        discount_given_ghs DECIMAL(16, 2), pending_revenue_ghs DECIMAL(16, 2)
    ) USING iceberg""",
    REJECTED_ROWS: """(
        source STRING, reason STRING, raw_row STRING, run_id STRING
    ) USING iceberg""",
    RECONCILIATION: """(
        run_id STRING, check_name STRING, expected BIGINT, actual BIGINT
    ) USING iceberg""",
    RUN_LOG: """(
        run_id STRING, status STRING, logged_at TIMESTAMP, detail STRING
    ) USING iceberg""",
}

# Made once the first build was working: the two requests in ADR-006, then the
# break-even margin in improvement.md. They are applied to tables in place, and to
# new namespaces after creating them, so every lake ends up the same.
# Each is (table, what to look for, change): it is skipped where already made.
LATER_CHANGES = [
    (ORDER_LINES, "column correction_reason", "ADD COLUMN correction_reason STRING"
     " COMMENT 'Finance''s reason, on corrected lines only' AFTER discount_ghs"),
    (EVENTS, "partition category", "ADD PARTITION FIELD category"),
    (PROMOTION_PERFORMANCE, "column break_even_margin_pct", "ADD COLUMNS ("
     "retail_discount_ghs DECIMAL(16, 2), ordinary_retail_discount_ghs DECIMAL(16, 2),"
     " retail_discount_ghs_lift DECIMAL(16, 2), retail_discount_ghs_lift_pct DECIMAL(10, 1),"
     " break_even_margin_pct DECIMAL(10, 1))"),
]


@dataclass(frozen=True)
class Lake:
    """One namespace of the catalog: curated for real runs, another for trials."""

    spark: SparkSession
    namespace: str

    def name(self, table: str) -> str:
        return f"{CATALOG}.{self.namespace}.{table}"

    def draft_name(self, table: str) -> str:
        return f"{self.name(table)}.branch_{DRAFT}"

    def read(self, table: str) -> DataFrame:
        return self.spark.table(self.name(table))

    def read_draft(self, table: str) -> DataFrame:
        return self.spark.table(self.draft_name(table))

    def create_tables(self) -> None:
        self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{self.namespace}")
        for table, definition in DEFINITIONS.items():
            self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.name(table)} {definition}")
        self.make_later_changes()

    def iceberg_table(self, table: str):
        return self.spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            self.spark._jsparkSession, self.name(table))

    def has(self, table: str, feature: str) -> bool:
        """Whether a table has a column or partition field, written as "column x"."""
        kind, name = feature.split()
        if kind == "column":
            return name in self.read(table).columns
        return name in [field.name() for field in self.iceberg_table(table).spec().fields()]

    def make_later_changes(self) -> list[str]:
        """Change the tables' columns and partitions where needed. Rewrites no data."""
        made = []
        for table, feature, change in LATER_CHANGES:
            if not self.has(table, feature):
                self.spark.sql(f"ALTER TABLE {self.name(table)} {change}")
                made.append(f"{table}: {change.split(' COMMENT')[0].lower()}")
        return made

    def is_built(self) -> bool:
        return self.spark.catalog.tableExists(self.name(RUN_LOG))

    def open_draft(self, table: str) -> None:
        """Start a draft from the published version, dropping any a failed run left."""
        self.spark.sql(f"ALTER TABLE {self.name(table)} CREATE OR REPLACE BRANCH {DRAFT}")

    def draft_version(self, table: str) -> int:
        return (self.spark.table(f"{self.name(table)}.refs")
                .filter(F.col("name") == DRAFT).first().snapshot_id)

    def tag(self, table: str, tag: str, version: int) -> None:
        """Give a version a name, which keeps it from being expired."""
        self.spark.sql(f"ALTER TABLE {self.name(table)}"
                       f" CREATE OR REPLACE TAG {tag} AS OF VERSION {version}")

    def publish_draft(self, table: str) -> None:
        """Point readers at the draft. They see the old version or the new, never a mix."""
        self.spark.sql(f"CALL {CATALOG}.system.fast_forward("
                       f"'{self.namespace}.{table}', 'main', '{DRAFT}')")
        self.spark.sql(f"ALTER TABLE {self.name(table)} DROP BRANCH {DRAFT}")


def replace_all(frame: DataFrame, table_name: str) -> None:
    """Replace every row of a table or draft in one commit."""
    frame.writeTo(table_name).overwrite(F.lit(True))


def replace_events(frame: DataFrame, table_name: str, condition: str = "true") -> None:
    """Replace the events that meet the condition, in one commit.

    Cleaned events are already grouped for writing, each task's rows sorted by
    category and time, so Iceberg is told not to shuffle them a second time and
    to close each file before starting the next.
    """
    (frame.writeTo(table_name).option("distribution-mode", "none")
     .option("fanout-enabled", "false").overwrite(F.expr(condition)))
