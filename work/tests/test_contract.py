from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pytest
from exports import (CORRECTION_HEADER, ORDER_FILE_COLUMNS, PROMOTION_HEADER, write_parquet,
                     write_reference)

from kloudkart import contract
from kloudkart.contract import ContractError

ORDER_FOLDER = "orders/export_date=2026-11-02"


@pytest.fixture
def export(tmp_path):
    """A valid export with one empty order file; tests change one thing about it."""
    write_reference(tmp_path)
    write_parquet(tmp_path / ORDER_FOLDER / "part-0.parquet", ORDER_FILE_COLUMNS)
    return tmp_path


def renamed(columns, old, new):
    return {new if name == old else name: kind for name, kind in columns.items()}


def test_a_valid_export_passes(spark, export):
    assert contract.check_files(export).files == 4


@pytest.mark.parametrize(("columns", "problem"), [
    pytest.param(renamed(ORDER_FILE_COLUMNS, "discount_ghs", "discount"),
                 "column discount_ghs is missing", id="renamed"),
    pytest.param(ORDER_FILE_COLUMNS | {"discount_ghs": pa.float64()},
                 "column discount_ghs is double, expected decimal(12,2)", id="new type"),
    pytest.param(ORDER_FILE_COLUMNS | {"voucher": pa.string()},
                 "column voucher is new", id="extra"),
    pytest.param(ORDER_FILE_COLUMNS | {"customer_id": pa.int64()},
                 "column customer_id is bigint, expected string", id="id back to a number"),
])
def test_a_changed_column_stops_the_run_and_is_named(spark, export, columns, problem):
    write_parquet(export / ORDER_FOLDER / "part-1.parquet", columns)
    with pytest.raises(ContractError) as error:
        contract.check_files(export)
    assert f"{ORDER_FOLDER}/part-1.parquet: {problem}" in str(error.value)


def test_order_files_before_august_2025_hold_numeric_customer_ids(spark, export):
    write_parquet(export / "orders/export_date=2025-07-02/part-0.parquet",
                  ORDER_FILE_COLUMNS | {"customer_id": pa.int64()})
    assert contract.check_files(export).files == 5


def test_a_renamed_csv_column_stops_the_run(spark, export):
    (export / "corrections/finance_corrections.csv").write_text(
        CORRECTION_HEADER.replace("correct_discount_ghs", "discount"))
    with pytest.raises(ContractError, match="column correct_discount_ghs is missing"):
        contract.check_files(export)


def test_an_unknown_file_stops_the_run(spark, export):
    (export / "orders/notes.txt").write_text("hello")
    with pytest.raises(ContractError, match="orders/notes.txt: not part of any known source"):
        contract.check_files(export)


def test_hidden_files_are_ignored_as_spark_ignores_them(spark, export):
    checkpoints = export / "reference/.ipynb_checkpoints"
    checkpoints.mkdir()
    (checkpoints / "promotions-checkpoint.csv").write_text(PROMOTION_HEADER)
    assert contract.check_files(export).files == 4


def test_a_missing_reference_file_stops_the_run(spark, export):
    (export / "reference/promotions.csv").unlink()
    with pytest.raises(ContractError, match="reference/promotions.csv: file is missing"):
        contract.check_files(export)


def test_a_long_list_of_problems_is_shortened():
    error = ContractError("Files", [f"problem {number}" for number in range(12)])
    assert "12 problem(s)" in str(error)
    assert str(error).endswith("... and 2 more")


ORDER_LINE = {"order_id": "KK-1", "line_no": 1, "order_ts": datetime(2026, 1, 5, 9, 0),
              "customer_id": 7, "product_id": 1, "category": "Fashion", "quantity": 1,
              "unit_price_ghs": Decimal("100.00"), "discount_ghs": Decimal("0.00"),
              "status": "delivered", "channel": "web", "export_date": date(2026, 2, 2)}
ORDER_LINE_SCHEMA = """order_id STRING, line_no INT, order_ts TIMESTAMP_NTZ, customer_id BIGINT,
    product_id INT, category STRING, quantity INT, unit_price_ghs DECIMAL(12, 2),
    discount_ghs DECIMAL(12, 2), status STRING, channel STRING, export_date DATE"""
EVENT = {"event_id": "E1", "session_id": "S1", "event_ts": datetime(2026, 1, 5, 9, 0),
         "event_type": "page_view", "category": "Fashion", "price_ghs": Decimal("1.00"),
         "order_id": None}
EVENT_SCHEMA = """event_id STRING, session_id STRING, event_ts TIMESTAMP_NTZ, event_type STRING,
    category STRING, price_ghs DECIMAL(12, 2), order_id STRING"""


@pytest.mark.parametrize(("change", "problem"), [
    ({"order_ts": None}, "missing order, line or time"),
    ({"customer_id": None}, "unreadable customer id"),
    ({"category": None}, "product not in the catalogue"),
    ({"quantity": 0}, "quantity below one"),
    ({"unit_price_ghs": None}, "missing or negative price"),
    ({"discount_ghs": Decimal("100.01")}, "discount negative or above the line's value"),
    ({"status": "refunded"}, "unknown status"),
    ({"channel": "kiosk"}, "unknown channel"),
])
def test_a_bad_order_line_stops_the_run(spark, change, problem):
    lines = spark.createDataFrame([ORDER_LINE, ORDER_LINE | change], ORDER_LINE_SCHEMA)
    with pytest.raises(ContractError) as error:
        contract.check_rows("order_lines", lines, contract.ORDER_RULES)
    assert f"{problem}: 1 row(s)" in error.value.problems


@pytest.mark.parametrize(("change", "problem"), [
    ({"session_id": None}, "missing event, session or time"),
    ({"event_type": "checkout"}, "unknown event type"),
    ({"category": None}, "product missing from an event that needs one"),
    ({"price_ghs": None}, "missing or negative price"),
    ({"event_type": "purchase"}, "purchase without an order, or the reverse"),
    ({"order_id": "KK-1"}, "purchase without an order, or the reverse"),
])
def test_a_bad_event_stops_the_run(spark, change, problem):
    events = spark.createDataFrame([EVENT, EVENT | change], EVENT_SCHEMA)
    with pytest.raises(ContractError) as error:
        contract.check_rows("events", events, contract.EVENT_RULES)
    assert f"{problem}: 1 row(s)" in error.value.problems


def test_good_rows_pass(spark):
    search = {"event_type": "search", "category": None, "price_ghs": None}
    gift = {"unit_price_ghs": Decimal("0.00")}
    contract.check_rows("events", spark.createDataFrame([EVENT, EVENT | search], EVENT_SCHEMA),
                        contract.EVENT_RULES)
    contract.check_rows("order_lines", spark.createDataFrame([ORDER_LINE, ORDER_LINE | gift],
                                                             ORDER_LINE_SCHEMA),
                        contract.ORDER_RULES)


def test_an_export_in_the_wrong_unit_stops_the_run_even_if_the_month_is_mostly_correct(
        spark, products):
    in_pesewas = {"export_date": date(2026, 2, 9), "unit_price_ghs": Decimal("10000.00")}
    lines = spark.createDataFrame([ORDER_LINE] * 5 + [ORDER_LINE | in_pesewas], ORDER_LINE_SCHEMA)
    with pytest.raises(ContractError) as error:
        contract.check_prices("order_lines", lines, products, "unit_price_ghs", "export_date")
    assert error.value.problems == [
        "2026-02-09: typical price is 100.00 times the catalogue price"]


def test_ordinary_discounted_prices_pass(spark, products):
    sale = ORDER_LINE | {"unit_price_ghs": Decimal("60.00")}
    contract.check_prices("order_lines", spark.createDataFrame([sale], ORDER_LINE_SCHEMA),
                          products, "unit_price_ghs", "export_date")
