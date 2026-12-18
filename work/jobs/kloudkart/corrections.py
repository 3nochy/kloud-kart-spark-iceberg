"""Apply Finance's corrected discounts to the order lines (F-05, F-06)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from kloudkart.cleaning import LINE_KEY
from kloudkart.tables import ORDER_LINES, Lake

BEFORE_CORRECTIONS, AFTER_CORRECTIONS = "before_corrections", "after_corrections"
NO_SUCH_ORDER = "correction for an order line that does not exist"


def merge_corrections(lake: Lake, corrections: DataFrame) -> None:
    """Merge the corrections into the draft.

    Applying the same corrections twice gives the same amounts, because each one
    states the correct discount rather than a change to it.
    """
    corrections.createOrReplaceTempView("finance_corrections")
    lake.spark.sql(f"""
        MERGE INTO {lake.draft_name(ORDER_LINES)} AS line
        USING finance_corrections AS fix
        ON line.order_id = fix.order_id AND line.line_no = fix.line_no
        WHEN MATCHED THEN UPDATE SET
            discount_ghs = fix.correct_discount_ghs,
            correction_reason = fix.reason,
            revenue_ghs = CAST(line.quantity * line.unit_price_ghs
                               - fix.correct_discount_ghs AS DECIMAL(14, 2))
    """)


def merge_for_audit(lake: Lake, corrections: DataFrame) -> dict[str, int]:
    """Merge the corrections. Returns the versions before and after, by their audit tag.

    The tags themselves are set once the draft is published. Set earlier, they
    would point an auditor at unchecked data if the run then failed.
    """
    before = lake.draft_version(ORDER_LINES)
    merge_corrections(lake, corrections)
    return {BEFORE_CORRECTIONS: before, AFTER_CORRECTIONS: lake.draft_version(ORDER_LINES)}


def count_applied(corrections: DataFrame, order_lines: DataFrame) -> int:
    """Count corrections whose amount and reason are now the ones on the order line."""
    return (order_lines.join(F.broadcast(corrections), LINE_KEY)
            .filter("discount_ghs = correct_discount_ghs AND correction_reason = reason")
            .count())


def describe_rejected(rejected: DataFrame, run_id: str) -> DataFrame:
    return rejected.select(
        F.lit("finance_corrections.csv").alias("source"),
        F.lit(NO_SUCH_ORDER).alias("reason"),
        F.to_json(F.struct("*")).alias("raw_row"),
        F.lit(run_id).alias("run_id"))
