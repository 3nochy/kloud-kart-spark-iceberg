import logging
import os
import time
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from exports import write_small_export

import maintain_tables
import rebuild_history
import reprocess_month
from kloudkart import recovery
from kloudkart.months import Month
from kloudkart.recovery import RecoveryError
from kloudkart.runs import log_status
from kloudkart.tables import EVENTS, ORDER_LINES, RECONCILIATION, Lake

DAY = 24 * 3600


@pytest.fixture
def export(tmp_path):
    write_small_export(tmp_path)
    return tmp_path


@pytest.fixture
def lake(spark, request, export):
    """A rebuild, then two month runs: several versions and many small run-log files."""
    lake = Lake(spark, request.node.name.split("[")[0])
    rebuild_history.run(spark, export, lake.namespace)
    for month in ("2026-03", "2026-06"):
        reprocess_month.run(spark, export, lake.namespace, Month.parse(month))
    return lake


def maintain(lake, keep_runs=1, stray_hours=1):
    maintain_tables.run(lake.spark, lake.namespace, keep_runs, stray_hours)


def contents(lake):
    return [sorted(map(tuple, lake.read(table).collect()), key=str)
            for table in (EVENTS, ORDER_LINES)]


def published_runs(lake):
    return [run.run_id for run in recovery.list_runs(lake)
            if run.status == "published" and run.job != "maintain"]


def live_files(lake, table):
    return lake.spark.table(f"{lake.name(table)}.files").count()


def versions(lake, table):
    return lake.spark.table(f"{lake.name(table)}.snapshots").count()


def test_small_files_are_merged_without_changing_any_row(lake, caplog):
    before, check_files = contents(lake), live_files(lake, RECONCILIATION)
    # The job's own report on this table shows what the merge saw if the check fails.
    caplog.set_level(logging.INFO, logger="kloudkart")
    maintain(lake)
    report = [record.getMessage() for record in caplog.records
              if record.getMessage().startswith(f"{RECONCILIATION}:")
              or record.getMessage().startswith(f"{RECONCILIATION} ")]
    assert check_files > 1 and live_files(lake, RECONCILIATION) == 1, report
    assert contents(lake) == before


def test_old_versions_go_but_the_audit_versions_stay_readable(lake):
    before = versions(lake, ORDER_LINES)
    maintain(lake)
    assert versions(lake, ORDER_LINES) < before
    revenue = [lake.spark.sql(f"SELECT revenue_ghs FROM {lake.name(ORDER_LINES)}"
                              f" VERSION AS OF '{tag}' WHERE order_id = 'KK-2'").first()[0]
               for tag in ("before_corrections", "after_corrections")]
    assert revenue == [Decimal("100.00"), Decimal("75.00")]


def test_a_rollback_can_still_reach_each_kept_run(lake):
    first_month, second_month = published_runs(lake)[-2:]
    maintain(lake, keep_runs=2)
    recovery.roll_back(lake, first_month)
    recovery.roll_back(lake, second_month)


def test_a_rollback_past_the_kept_runs_is_refused(lake):
    rebuild = published_runs(lake)[0]
    maintain(lake, keep_runs=1)
    with pytest.raises(RecoveryError, match="no longer exists"):
        recovery.roll_back(lake, rebuild)


def test_only_stray_files_old_enough_are_removed(lake):
    folder = Path(lake.iceberg_table(EVENTS).location().removeprefix("file:")) / "data"
    old, recent = folder / "left-by-a-killed-job.parquet", folder / "being-written.parquet"
    for path in (old, recent):
        path.write_bytes(b"not a finished file")
    two_days_ago = time.time() - 2 * DAY
    os.utime(old, (two_days_ago, two_days_ago))
    maintain(lake, stray_hours=24)
    assert not old.exists() and recent.exists()
    recent.unlink()


def test_running_it_again_merges_and_removes_nothing_more(lake):
    maintain(lake)
    after_first = [(live_files(lake, table), versions(lake, table))
                   for table in (EVENTS, ORDER_LINES)]
    maintain(lake)
    assert [(live_files(lake, table), versions(lake, table))
            for table in (EVENTS, ORDER_LINES)] == after_first


def test_it_refuses_to_start_while_a_run_is_unfinished(lake):
    log_status(lake, "month-20260101T000000Z", "started", f"{date(2026, 1, 1)}")
    before = versions(lake, ORDER_LINES)
    with pytest.raises(RecoveryError, match="Fix these first"):
        maintain(lake)
    assert versions(lake, ORDER_LINES) == before


def test_the_run_is_recorded(lake):
    maintain(lake)
    last = recovery.list_runs(lake)[-1]
    assert (last.job, last.status) == ("maintain", "published")
