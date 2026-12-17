"""Checks that stop a run before wrong data can reach the curated tables.

check_files runs first and reads only file headers. check_rows and check_prices
run on cleaned data, before it is published.
"""

import csv
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from kloudkart import schemas
from kloudkart.cleaning import EVENT_TYPES
from kloudkart.sources import TEXT_CUSTOMER_EXPORTS_FROM, export_date_of

HEADER_READERS = 16
PROBLEMS_SHOWN = 10
# A typical price sits at its catalogue price. Cedis read as pesewas, or the
# reverse, move it by a factor of 100, far outside this range.
LOWEST_PRICE_RATIO, HIGHEST_PRICE_RATIO = 0.5, 2.0

# How Parquet files name a type, against how Spark names it.
SPARK_TYPE_OF = {
    "string": "string",
    "int64": "bigint",
    "int32": "int",
    "double": "double",
    "decimal128(12, 2)": "decimal(12,2)",
    "date32[day]": "date",
    "timestamp[us]": "timestamp_ntz",
    "timestamp[us, tz=UTC]": "timestamp",
}

EVENT_RULES = {
    "missing event, session or time": (
        "event_id IS NOT NULL AND session_id IS NOT NULL AND event_ts IS NOT NULL"),
    "unknown event type": f"event_type IN {EVENT_TYPES}",
    "product missing from an event that needs one": (
        "event_type = 'search' OR category IS NOT NULL"),
    "missing or negative price": "event_type = 'search' OR price_ghs >= 0",
    "purchase without an order, or the reverse": (
        "(event_type = 'purchase') = (order_id IS NOT NULL)"),
}

ORDER_RULES = {
    "missing order, line or time": (
        "order_id IS NOT NULL AND line_no IS NOT NULL AND order_ts IS NOT NULL"),
    "unreadable customer id": "customer_id IS NOT NULL",
    "product not in the catalogue": "category IS NOT NULL",
    "quantity below one": "quantity >= 1",
    "missing or negative price": "unit_price_ghs >= 0",
    "discount negative or above the line's value": (
        "discount_ghs BETWEEN 0 AND quantity * unit_price_ghs"),
    "unknown status": "status IN ('delivered', 'cancelled', 'returned', 'pending')",
    "unknown channel": "channel IN ('web', 'app', 'whatsapp')",
}


class ContractError(Exception):
    """The data differs from what the pipeline was built for."""

    outcome = ", nothing was published"

    def __init__(self, subject: str, problems: list[str]):
        self.problems = problems
        shown = "\n".join(f"  - {problem}" for problem in problems[:PROBLEMS_SHOWN])
        hidden = len(problems) - PROBLEMS_SHOWN
        more = f"\n  ... and {hidden:,} more" if hidden > 0 else ""
        super().__init__(f"{subject}: {len(problems):,} problem(s){self.outcome}\n"
                         f"{shown}{more}")


@dataclass(frozen=True)
class RawExport:
    """What the file check found, counted from file headers rather than by Spark."""

    files: int
    event_rows: int
    order_rows: int


@dataclass(frozen=True)
class ExpectedFile:
    """The columns one raw file must have. Folder columns are not inside the file."""

    layout: str
    folder_columns: frozenset[str] = frozenset()

    def columns(self) -> dict[str, str]:
        return {field.name: field.dataType.simpleString()
                for field in StructType.fromDDL(self.layout)
                if field.name not in self.folder_columns}


OLD_EVENTS = ExpectedFile(schemas.EVENTS_OLD_PLATFORM, frozenset({"year", "month"}))
NEW_EVENTS = ExpectedFile(schemas.EVENTS_NEW_PLATFORM, frozenset({"ingest_date"}))
NUMERIC_ORDERS = ExpectedFile(schemas.ORDERS_NUMERIC_CUSTOMER, frozenset({"export_date"}))
TEXT_ORDERS = ExpectedFile(schemas.ORDERS_TEXT_CUSTOMER, frozenset({"export_date"}))
REFERENCE_FILES = {
    "reference/products.parquet": ExpectedFile(schemas.PRODUCTS),
    "reference/promotions.csv": ExpectedFile(schemas.PROMOTIONS),
    "corrections/finance_corrections.csv": ExpectedFile(schemas.CORRECTIONS),
}


def expected_for(relative_path: Path) -> ExpectedFile | None:
    """Find which known source a file belongs to, or None if it belongs to none."""
    if str(relative_path) in REFERENCE_FILES:
        return REFERENCE_FILES[str(relative_path)]
    if relative_path.suffix != ".parquet":
        return None
    folder = relative_path.parent
    if folder.match("clickstream/year=*/month=*"):
        return OLD_EVENTS
    if folder.match("clickstream/ingest_date=*"):
        return NEW_EVENTS
    if folder.match("orders/export_date=*"):
        is_text = export_date_of(folder) >= TEXT_CUSTOMER_EXPORTS_FROM
        return TEXT_ORDERS if is_text else NUMERIC_ORDERS
    return None


def is_hidden(relative_path: Path) -> bool:
    """Spark never reads these names, such as the copies JupyterLab keeps of opened files."""
    return any(part.startswith((".", "_")) for part in relative_path.parts)


def differences(expected: dict[str, str], actual: dict[str, str]) -> Iterator[str]:
    for name in expected.keys() - actual.keys():
        yield f"column {name} is missing"
    for name in actual.keys() - expected.keys():
        yield f"column {name} is new"
    for name in expected.keys() & actual.keys():
        if expected[name] != actual[name]:
            yield f"column {name} is {actual[name]}, expected {expected[name]}"


def parquet_header(path: Path) -> tuple[dict[str, str], int]:
    """Read a file's columns and row count without reading its data."""
    with pq.ParquetFile(path) as parquet_file:
        columns = {column.name: SPARK_TYPE_OF.get(str(column.type), str(column.type))
                   for column in parquet_file.schema_arrow}
        return columns, parquet_file.metadata.num_rows


def csv_header(path: Path) -> list[str]:
    with path.open(newline="", encoding="utf-8") as csv_file:
        return next(csv.reader(csv_file), [])


def inspect_file(path: Path, expected: dict[str, str]) -> tuple[list[str], int]:
    """Return what is wrong with a file's columns, and its row count if it is Parquet."""
    rows = 0
    if path.suffix == ".csv":
        # A CSV has no types, so only its names can be compared here. Spark
        # rejects unreadable values when it loads the file.
        actual = {name: expected.get(name, "") for name in csv_header(path)}
    else:
        actual, rows = parquet_header(path)
    return sorted(differences(expected, actual)), rows


def check_files(data: Path) -> RawExport:
    """Compare every raw file with its expected columns, and count the raw rows.

    Reading with a fixed schema is not enough: Spark fills a renamed column with
    empty values and reports no error.
    """
    paths = sorted(path for path in data.rglob("*")
                   if path.is_file() and not is_hidden(path.relative_to(data)))
    sources = [expected_for(path.relative_to(data)) for path in paths]
    columns_of = {source: source.columns() for source in set(sources) - {None}}
    missing = [f"{name}: file is missing" for name in REFERENCE_FILES
               if not (data / name).is_file()]

    def inspect(path: Path, source: ExpectedFile | None) -> tuple[list[str], int]:
        if source is None:
            return ["not part of any known source"], 0
        return inspect_file(path, columns_of[source])

    with ThreadPoolExecutor(HEADER_READERS) as readers:
        inspected = list(readers.map(inspect, paths, sources))
    found = [f"{path.relative_to(data)}: {problem}"
             for path, (problems, _) in zip(paths, inspected) for problem in problems]
    if missing or found:
        raise ContractError(f"Raw files in {data.name}", missing + found)

    def rows_in(folder: str) -> int:
        return sum(rows for path, (_, rows) in zip(paths, inspected)
                   if path.relative_to(data).parts[0] == folder)

    return RawExport(len(paths), rows_in("clickstream"), rows_in("orders"))


def check_rows(table: str, frame: DataFrame, rules: dict[str, str]) -> None:
    """Stop if any row breaks a rule. A rule that cannot be decided counts as broken."""
    broken = frame.agg(*[F.count_if(~F.coalesce(F.expr(rule), F.lit(False))).alias(name)
                         for name, rule in rules.items()]).first().asDict()
    problems = [f"{name}: {rows:,} row(s)" for name, rows in broken.items() if rows]
    if problems:
        raise ContractError(f"Rows of {table}", problems)


def check_prices(table: str, frame: DataFrame, products: DataFrame, price: str,
                 batch: str) -> None:
    """Stop if a batch's typical price is far from the catalogue, as a unit change would be.

    Batches are as small as the data allows. Within a whole month, the correct
    rows could outnumber those of one changed export and hide it.
    """
    list_prices = F.broadcast(products.select("product_id", "list_price_ghs"))
    ratio = F.expr(f"CAST({price} AS DOUBLE) / CAST(list_price_ghs AS DOUBLE)")
    batches = (frame.join(list_prices, "product_id")
               .groupBy(F.expr(batch).alias("batch"))
               .agg(F.percentile_approx(ratio, 0.5).alias("typical_ratio"))
               .filter(~F.col("typical_ratio").between(LOWEST_PRICE_RATIO, HIGHEST_PRICE_RATIO))
               .orderBy("batch").collect())
    if batches:
        raise ContractError(f"Prices of {table}", [
            f"{row.batch}: typical price is {row.typical_ratio:.2f} times the catalogue price"
            for row in batches])


def check_cleaned(order_lines: DataFrame, events: DataFrame, products: DataFrame) -> None:
    """Every check on cleaned rows, for a whole history or a single month."""
    check_rows("order_lines", order_lines, ORDER_RULES)
    check_rows("events", events, EVENT_RULES)
    check_prices("order_lines", order_lines, products, "unit_price_ghs", "export_date")
    check_prices("events", events, products, "price_ghs", "to_date(event_ts)")
