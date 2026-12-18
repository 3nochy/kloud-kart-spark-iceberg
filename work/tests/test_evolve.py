from decimal import Decimal

import pytest
from exports import write_small_export

import evolve_tables
import rebuild_history
from kloudkart import tables
from kloudkart.tables import EVENTS, ORDER_LINES, RUN_LOG, Lake


@pytest.fixture
def export(tmp_path):
    write_small_export(tmp_path)
    return tmp_path


@pytest.fixture
def old_lake(spark, request, export, monkeypatch):
    """Tables in the state the curated ones were in before the changes were asked for.

    Today's code always writes the reason, so the column is dropped after the build.
    Iceberg tracks columns by id, so the values in the files are no longer read.
    """
    lake = Lake(spark, request.node.name.split("[")[0])
    with monkeypatch.context() as before_the_changes:
        before_the_changes.setattr(tables, "LATER_CHANGES", [
            change for change in tables.LATER_CHANGES if change[0] == ORDER_LINES])
        rebuild_history.run(spark, export, lake.namespace)
    spark.sql(f"ALTER TABLE {lake.name(ORDER_LINES)} DROP COLUMN correction_reason")
    return lake


def evolve(lake, export):
    evolve_tables.run(lake.spark, export, lake.namespace)


def files(lake, table):
    return {row.file_path: row.spec_id
            for row in lake.spark.table(f"{lake.name(table)}.files").collect()}


def contents(lake, table, leaving_out=()):
    return sorted(map(tuple, lake.read(table).drop(*leaving_out).collect()), key=str)


def reasons(lake):
    return {row.order_id: row.correction_reason for row in lake.read(ORDER_LINES).collect()}


def test_old_tables_lack_both_changes(old_lake):
    assert not old_lake.has(ORDER_LINES, "column correction_reason")
    assert not old_lake.has(EVENTS, "partition category")


def test_each_corrected_line_gets_its_reason_and_no_other_line_does(old_lake, export):
    evolve(old_lake, export)
    assert reasons(old_lake) == {"KK-1": None, "KK-2": "not recorded", "KK-3": None}


def test_only_the_files_holding_corrected_lines_are_rewritten(old_lake, export):
    before = files(old_lake, ORDER_LINES)
    evolve(old_lake, export)
    after = files(old_lake, ORDER_LINES)
    assert len(before) == len(after) == 3
    assert len(before.keys() & after.keys()) == 2


def test_only_the_recent_months_of_events_move_to_the_new_layout(old_lake, export):
    january = {path for path in files(old_lake, EVENTS) if "2025-01" in path}
    evolve(old_lake, export)
    after = files(old_lake, EVENTS)
    assert january <= after.keys()
    assert {spec for path, spec in after.items() if path not in january} == {1}


def test_nothing_changes_but_the_new_column(old_lake, export):
    before = [contents(old_lake, table) for table in (EVENTS, ORDER_LINES)]
    evolve(old_lake, export)
    assert contents(old_lake, EVENTS) == before[0]
    assert contents(old_lake, ORDER_LINES, leaving_out=["correction_reason"]) == before[1]


def test_the_audit_versions_still_read_as_they_did(old_lake, export):
    evolve(old_lake, export)
    revenue = [old_lake.spark.sql(f"SELECT revenue_ghs FROM {old_lake.name(ORDER_LINES)}"
                                  f" VERSION AS OF '{tag}' WHERE order_id = 'KK-2'").first()[0]
               for tag in ("before_corrections", "after_corrections")]
    assert revenue == [Decimal("100.00"), Decimal("75.00")]


def test_running_it_again_changes_nothing(old_lake, export):
    evolve(old_lake, export)
    first = [files(old_lake, table) for table in (EVENTS, ORDER_LINES)]
    evolve(old_lake, export)
    assert [files(old_lake, table) for table in (EVENTS, ORDER_LINES)] == first


def test_a_rebuild_afterwards_gives_the_same_tables(old_lake, export):
    evolve(old_lake, export)
    evolved = [contents(old_lake, table) for table in (EVENTS, ORDER_LINES)]
    rebuild_history.run(old_lake.spark, export, old_lake.namespace)
    assert [contents(old_lake, table) for table in (EVENTS, ORDER_LINES)] == evolved


def test_a_new_namespace_starts_with_both_changes(spark, export):
    lake = Lake(spark, "test_new_namespace")
    rebuild_history.run(spark, export, lake.namespace)
    assert lake.has(ORDER_LINES, "column correction_reason")
    assert lake.has(EVENTS, "partition category")
    assert reasons(lake)["KK-2"] == "not recorded"


def test_the_run_is_recorded(old_lake, export):
    evolve(old_lake, export)
    statuses = [row.status for row in old_lake.read(RUN_LOG).orderBy("logged_at").collect()]
    assert statuses[-2:] == ["started", "published"]
