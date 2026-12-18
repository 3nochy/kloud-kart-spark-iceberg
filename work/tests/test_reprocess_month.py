from datetime import date, datetime
from decimal import Decimal

import pytest
from exports import (CORRECTION_HEADER, NEW_EVENT_COLUMNS, purchase, write_june_orders,
                     write_parquet, write_small_export)

import rebuild_history
import reprocess_month
from kloudkart.contract import ContractError
from kloudkart.months import Month
from kloudkart.tables import EVENTS, ORDER_LINES, RUN_LOG, Lake

MARCH, JUNE = Month(date(2026, 3, 1)), Month(date(2026, 6, 1))


@pytest.fixture
def export(tmp_path):
    write_small_export(tmp_path)
    return tmp_path


@pytest.fixture
def lake(spark, request, export):
    """A namespace of its own for each test, already built once."""
    lake = Lake(spark, request.node.name.split("[")[0])
    rebuild_history.run(spark, export, lake.namespace)
    return lake


def reprocess(lake, export, month):
    reprocess_month.run(lake.spark, export, lake.namespace, month)


def contents(lake):
    return [sorted(map(tuple, lake.read(table).collect()), key=str)
            for table in (EVENTS, ORDER_LINES)]


def files_outside(lake, table, partition):
    return {row.file_path for row in lake.spark.table(f"{lake.name(table)}.files").collect()
            if row.partition[0] != partition}


@pytest.mark.parametrize("month", ["2025-01", "2026-03", "2026-06"])
def test_reprocessing_any_month_gives_what_the_full_rebuild_gave(lake, export, month):
    rebuilt = contents(lake)
    reprocess(lake, export, Month.parse(month))
    reprocess(lake, export, Month.parse(month))
    assert contents(lake) == rebuilt


def test_files_of_other_months_are_not_rewritten(lake, export):
    # Iceberg stores a month partition as the number of months since January 1970.
    march = (MARCH.start.year - 1970) * 12 + MARCH.start.month - 1
    before = [files_outside(lake, table, march) for table in (EVENTS, ORDER_LINES)]
    reprocess(lake, export, MARCH)
    assert before == [files_outside(lake, table, march) for table in (EVENTS, ORDER_LINES)]


def test_a_new_order_status_reaches_the_table(lake, export):
    write_june_orders(export, "export_date=2026-07-08", datetime(2026, 7, 8, 2, 15), "delivered")
    reprocess(lake, export, JUNE)
    [line] = lake.read(ORDER_LINES).filter("order_id = 'KK-3'").collect()
    assert line.status == "delivered"


def test_an_event_that_arrived_in_the_next_month_is_included(lake, export):
    late = purchase("KK-3", datetime(2026, 6, 30, 23, 50), platform="new")[0]
    write_parquet(export / "clickstream/ingest_date=2026-07-04/part-0.parquet",
                  NEW_EVENT_COLUMNS, [late | {"event_id": "late"}])
    reprocess(lake, export, JUNE)
    assert lake.read(EVENTS).filter("event_id = 'late'").count() == 1


def test_only_the_months_own_corrections_are_applied(lake, export):
    (export / "corrections/finance_corrections.csv").write_text(
        CORRECTION_HEADER + "KK-1,1,5.00,changed,2026-09-18\nKK-2,1,30.00,changed,2026-09-18\n")
    reprocess(lake, export, MARCH)
    discounts = {row.order_id: row.discount_ghs for row in lake.read(ORDER_LINES).collect()}
    assert (discounts["KK-1"], discounts["KK-2"]) == (Decimal("0.00"), Decimal("30.00"))


def test_an_order_and_its_purchase_can_straddle_midnight_on_the_first(lake, export):
    just_before = datetime(2026, 5, 31, 23, 59, 40)
    write_parquet(export / "clickstream/ingest_date=2026-06-05/part-0.parquet",
                  NEW_EVENT_COLUMNS, purchase("KK-3", just_before, platform="new"))
    june_view = purchase("KK-4", datetime(2026, 6, 5, 9, 0), platform="new")[0]
    write_parquet(export / "clickstream/ingest_date=2026-06-05/part-1.parquet",
                  NEW_EVENT_COLUMNS, [june_view])
    moved = {"order_ts": datetime(2026, 6, 1, 0, 0, 20)}
    for folder, day in (("export_date=2026-07-02", 2), ("export_date=2026-07-05", 5)):
        write_june_orders(export, folder, datetime(2026, 7, day, 2, 15), "returned", **moved)
    rebuild_history.run(lake.spark, export, lake.namespace)
    rebuilt = contents(lake)
    reprocess(lake, export, Month(date(2026, 5, 1)))
    reprocess(lake, export, JUNE)
    assert contents(lake) == rebuilt


def test_a_month_without_data_stops_the_run_and_deletes_nothing(lake, export):
    published = contents(lake)
    with pytest.raises(ContractError, match="the exports hold no events for it"):
        reprocess(lake, export, Month(date(2030, 1, 1)))
    assert contents(lake) == published
    assert lake.read(RUN_LOG).filter("status = 'stopped'").count() == 1


def test_reprocessing_before_any_rebuild_is_refused(spark, export):
    with pytest.raises(ContractError, match="run rebuild_history.py first"):
        reprocess_month.run(spark, export, "never_built", MARCH)


@pytest.mark.parametrize(("text", "start", "end"), [
    ("2025-12", date(2025, 12, 1), date(2026, 1, 1)),
    ("2026-02", date(2026, 2, 1), date(2026, 3, 1))])
def test_a_month_ends_where_the_next_begins(text, start, end):
    month = Month.parse(text)
    assert (month.start, month.end) == (start, end)
