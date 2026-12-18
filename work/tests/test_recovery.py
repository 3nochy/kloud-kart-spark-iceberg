import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest
from exports import write_june_orders, write_small_export

import rebuild_history
import recover
import reprocess_month
from kloudkart import recovery
from kloudkart.months import Month
from kloudkart.recovery import RecoveryError
from kloudkart.runs import recorded_run
from kloudkart.tables import EVENTS, ORDER_LINES, RUN_LOG, Lake


class Killed(Exception):
    """Stands in for a job that dies without a chance to tidy up."""


@pytest.fixture
def export(tmp_path):
    write_small_export(tmp_path)
    return tmp_path


@pytest.fixture
def lake(spark, request, export):
    lake = Lake(spark, request.node.name.split("[")[0])
    rebuild_history.run(spark, export, lake.namespace)
    return lake


@pytest.fixture
def changed_export(export):
    """The same export after one order was delivered instead of returned."""
    write_june_orders(export, "export_date=2026-07-08", datetime(2026, 7, 8, 2, 15), "delivered")
    return export


def kill(*_):
    raise Killed


@pytest.fixture
def killed_before_publishing(lake, changed_export, monkeypatch):
    with monkeypatch.context() as patch, pytest.raises(Killed):
        patch.setattr(rebuild_history, "record_checks", kill)
        rebuild_history.run(lake.spark, changed_export, lake.namespace)
    return lake


@pytest.fixture
def killed_while_publishing(lake, changed_export, monkeypatch):
    """Order lines are published, events are not."""
    publish = Lake.publish_draft
    with monkeypatch.context() as patch, pytest.raises(Killed):
        patch.setattr(Lake, "publish_draft", lambda self, table: (
            kill() if table == EVENTS else publish(self, table)))
        rebuild_history.run(lake.spark, changed_export, lake.namespace)
    return lake


def order_status(lake, version=""):
    return lake.spark.sql(f"SELECT status FROM {lake.name(ORDER_LINES)} {version}"
                          " WHERE order_id = 'KK-3'").first()[0]


def problems(lake):
    return recovery.describe(lake)[1]


def versions(lake, table):
    return lake.spark.table(f"{lake.name(table)}.snapshots").count()


def test_a_finished_run_needs_no_attention(lake):
    assert problems(lake) == []


def test_a_run_killed_before_publishing_is_invisible_to_readers(killed_before_publishing):
    lake = killed_before_publishing
    assert order_status(lake) == "returned"
    assert order_status(lake, "VERSION AS OF 'after_corrections'") == "returned"
    assert any("readers saw none of it" in problem for problem in problems(lake))
    assert any("order_lines has leftovers: 1 draft" in problem for problem in problems(lake))


def test_cleaning_removes_what_a_killed_run_left_and_nothing_else(killed_before_publishing):
    lake = killed_before_publishing
    published = len(recovery.publications(lake, ORDER_LINES))
    recovery.clean(lake)
    assert problems(lake) == []
    assert order_status(lake) == "returned"
    assert order_status(lake, "VERSION AS OF 'before_corrections'") == "returned"
    assert len(recovery.publications(lake, ORDER_LINES)) == published
    assert lake.read(RUN_LOG).filter("status = 'abandoned'").count() == 1


def test_cleaning_removes_a_file_whose_write_was_cut_short(lake):
    location = lake.iceberg_table(EVENTS).location().removeprefix("file:")
    partition = next(path for path in Path(location, "data").iterdir() if path.is_dir())
    (partition / "cut-short.parquet").write_bytes(b"PAR1 only the beginning")
    assert problems(lake) == ["events has leftovers: 1 unfinished file(s)"]
    recovery.clean(lake)
    assert not (partition / "cut-short.parquet").exists()
    assert lake.read(EVENTS).count() == 6


def test_cleaning_keeps_earlier_published_versions(lake, export):
    first = recovery.publications(lake, ORDER_LINES)[-1][1]
    rebuild_history.run(lake.spark, export, lake.namespace)
    before = versions(lake, ORDER_LINES)
    recovery.clean(lake)
    assert versions(lake, ORDER_LINES) == before
    assert order_status(lake, f"VERSION AS OF {first}") == "returned"


def test_a_half_published_run_is_reported_and_not_cleaned(killed_while_publishing):
    lake = killed_while_publishing
    assert order_status(lake) == "delivered"
    assert any("changed what readers see in order_lines" in problem
               for problem in problems(lake))
    with pytest.raises(RecoveryError, match="run the job again or roll back first"):
        recovery.clean(lake)


def test_running_the_job_again_settles_a_half_published_run(
        killed_while_publishing, changed_export):
    lake = killed_while_publishing
    rebuild_history.run(lake.spark, changed_export, lake.namespace)
    recovery.clean(lake)
    assert problems(lake) == []


def test_another_job_does_not_settle_a_half_published_run(
        killed_while_publishing, changed_export):
    lake = killed_while_publishing
    reprocess_month.run(lake.spark, changed_export, lake.namespace, Month.parse("2025-01"))
    assert recovery.half_published(lake)


def roll_back(lake, run_id):
    with recorded_run(lake, "rollback", f"to {run_id}"):
        recovery.roll_back(lake, run_id)


def test_rolling_back_undoes_a_half_published_run(killed_while_publishing):
    lake = killed_while_publishing
    roll_back(lake, recovery.list_runs(lake)[0].run_id)
    assert order_status(lake) == "returned"
    recovery.clean(lake)
    assert problems(lake) == []


def test_a_rollback_can_itself_be_undone(lake, changed_export):
    rebuild_history.run(lake.spark, changed_export, lake.namespace)
    first, second = [run.run_id for run in recovery.list_runs(lake)]
    roll_back(lake, first)
    assert order_status(lake) == "returned"
    recovery.clean(lake)
    roll_back(lake, second)
    assert order_status(lake) == "delivered"


def test_only_a_published_run_can_be_rolled_back_to(killed_before_publishing):
    lake = killed_before_publishing
    with pytest.raises(RecoveryError, match="not a published run"):
        recovery.roll_back(lake, recovery.list_runs(lake)[-1].run_id)
    with pytest.raises(RecoveryError, match="not a published run"):
        recovery.roll_back(lake, "rebuild-unknown")


def test_a_job_whose_terminal_was_closed_is_still_found(tmp_path, monkeypatch):
    job = tmp_path / "some_job.py"
    # The job only has to stay alive while it is looked for; it is killed straight after.
    job.write_text("import time; time.sleep(60)")
    monkeypatch.setattr(recover, "JOB_FOLDER", f"{tmp_path}/")
    with subprocess.Popen([sys.executable, str(job)]) as process:
        assert recover.jobs_running() == ["some_job.py"]
        process.kill()
    assert recover.jobs_running() == []
