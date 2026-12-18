import argparse
from datetime import datetime
from decimal import Decimal

import pytest
from exports import (CORRECTION_HEADER, NEW_EVENT_COLUMNS, ORDER_FILE_COLUMNS, purchase,
                     write_june_orders, write_parquet, write_small_export)
from pyspark.errors import PySparkException

import rebuild_history
from kloudkart.contract import ContractError
from kloudkart.reconcile import ReconciliationError
from kloudkart.runs import namespace_argument
from kloudkart.tables import (EVENTS, ORDER_LINES, RECONCILIATION, REJECTED_ROWS, RUN_LOG, Lake)


@pytest.fixture
def export(tmp_path):
    write_small_export(tmp_path)
    return tmp_path


@pytest.fixture
def lake(spark, request):
    """A namespace of its own for each test."""
    return Lake(spark, request.node.name.split("[")[0])


def rebuild(lake, export):
    rebuild_history.run(lake.spark, export, lake.namespace)


def rows(frame):
    return sorted(map(tuple, frame.collect()), key=str)


def statuses(lake):
    return [row.status for row in lake.read(RUN_LOG).orderBy("logged_at").collect()]


def test_a_rebuild_publishes_clean_tables(lake, export):
    rebuild(lake, export)

    assert lake.read(EVENTS).count() == 6
    lines = {line.order_id: line for line in lake.read(ORDER_LINES).collect()}
    assert sorted(lines) == ["KK-1", "KK-2", "KK-3"]
    assert lines["KK-2"].order_ts == datetime(2026, 3, 17, 18, 30)
    assert (lines["KK-2"].discount_ghs, lines["KK-2"].revenue_ghs) == (
        Decimal("25.00"), Decimal("75.00"))
    assert lines["KK-3"].status == "returned"
    assert statuses(lake) == ["started", "published"]


def test_rebuilding_twice_gives_the_same_tables(lake, export):
    rebuild(lake, export)
    first = [rows(lake.read(table)) for table in (EVENTS, ORDER_LINES)]
    rebuild(lake, export)
    assert [rows(lake.read(table)) for table in (EVENTS, ORDER_LINES)] == first


def test_revenue_before_and_after_corrections_can_both_be_read(lake, export):
    rebuild(lake, export)
    revenue = [lake.spark.sql(f"SELECT revenue_ghs FROM {lake.name(ORDER_LINES)}"
                              f" VERSION AS OF '{tag}' WHERE order_id = 'KK-2'").first()[0]
               for tag in ("before_corrections", "after_corrections")]
    assert revenue == [Decimal("100.00"), Decimal("75.00")]


def test_a_correction_without_an_order_is_kept_with_its_reason(lake, export):
    rebuild(lake, export)
    [rejected] = lake.read(REJECTED_ROWS).collect()
    assert rejected.reason == "correction for an order line that does not exist"
    assert '"order_id":"KK-99"' in rejected.raw_row


def test_every_check_of_a_run_is_recorded(lake, export):
    rebuild(lake, export)
    checks = {row.check_name: (row.expected, row.actual)
              for row in lake.read(RECONCILIATION).collect()}
    assert checks == {
        "events: raw less resent copies": (6, 6),
        "order lines: raw less repeated copies": (3, 3),
        "corrections: raw less repeats and rejected": (1, 1),
        "purchase events match order lines": (3, 3),
        "orders far from their purchase event": (0, 0)}


def rename_a_column(export):
    columns = {("discount" if name == "discount_ghs" else name): kind
               for name, kind in ORDER_FILE_COLUMNS.items()}
    write_parquet(export / "orders/export_date=2026-07-05/part-1.parquet", columns)


def add_an_unknown_status(export):
    write_june_orders(export, "export_date=2026-07-08", datetime(2026, 7, 8, 2, 15), "lost")


def add_an_order_without_a_purchase_event(export):
    write_june_orders(export, "export_date=2026-07-08", datetime(2026, 7, 8, 2, 15),
                      "delivered", order_id="KK-4")


def resend_an_event_with_another_time(export):
    view = purchase("KK-2", datetime(2026, 4, 17, 18, 30), platform="new")[0]
    write_parquet(export / "clickstream/ingest_date=2026-04-17/part-0.parquet",
                  NEW_EVENT_COLUMNS, [view])


def add_conflicting_corrections(export):
    (export / "corrections/finance_corrections.csv").write_text(
        CORRECTION_HEADER + "KK-2,1,25.00,not recorded,2026-09-18\n"
                            "KK-2,1,30.00,not recorded,2026-09-18\n")


@pytest.mark.parametrize(("damage", "error", "message"), [
    (rename_a_column, ContractError, "column discount_ghs is missing"),
    (add_an_unknown_status, ContractError, "unknown status"),
    (add_an_order_without_a_purchase_event, ReconciliationError,
     "purchase events match order lines: expected 4, found 3"),
    (resend_an_event_with_another_time, ReconciliationError,
     "events: raw less resent copies: expected 6, found 7"),
    (add_conflicting_corrections, PySparkException, "MERGE_CARDINALITY_VIOLATION"),
])
def test_a_run_that_stops_leaves_the_published_tables_alone(
        lake, export, damage, error, message):
    rebuild(lake, export)
    published = [rows(lake.read(table)) for table in (EVENTS, ORDER_LINES)]
    damage(export)

    with pytest.raises(error, match=message):
        rebuild(lake, export)

    assert [rows(lake.read(table)) for table in (EVENTS, ORDER_LINES)] == published
    assert statuses(lake)[-1] != "published"


def test_namespace_argument_refuses_names_unsafe_in_table_names():
    assert namespace_argument("trial_1") == "trial_1"
    for unsafe in ["trial-1", "curated.events", "x; DROP", ""]:
        with pytest.raises(argparse.ArgumentTypeError, match="letters, digits and underscores"):
            namespace_argument(unsafe)
