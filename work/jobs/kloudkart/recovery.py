"""Find out what a failed run left behind, remove it, and go back to an earlier run."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F

from kloudkart.contract import ContractError
from kloudkart.runs import log_status, logger
from kloudkart.tables import (CATALOG, DEFINITIONS, DRAFT, EVENTS, ORDER_LINES, PRODUCTS,
                              PROMOTION_PERFORMANCE, PROMOTIONS, REJECTED_ROWS, RUN_LOG, Lake)

# What a rebuild publishes. Only these go back together when a run is undone.
REBUILT_TABLES = (ORDER_LINES, EVENTS, PRODUCTS, PROMOTIONS, REJECTED_ROWS)
RESULT_TABLES = (*REBUILT_TABLES, PROMOTION_PERFORMANCE)
JOBS_THAT_SET_EVERY_TABLE = ("rebuild", "rollback")


class RecoveryError(ContractError):
    """The tables need attention, or are not in a state this command can work on."""

    outcome = ""


@dataclass(frozen=True)
class Run:
    run_id: str
    status: str
    detail: str
    started: datetime
    ended: datetime

    @property
    def job(self) -> str:
        return self.run_id.split("-")[0]

    @property
    def is_unfinished(self) -> bool:
        return self.status == "started"


def list_runs(lake: Lake) -> list[Run]:
    """Every run with its last known status, oldest first."""
    rows = (lake.read(RUN_LOG).groupBy("run_id")
            .agg(F.max_by("status", "logged_at").alias("status"),
                 F.min_by("detail", "logged_at").alias("detail"),
                 F.min("logged_at").alias("started"), F.max("logged_at").alias("ended"))
            .orderBy("started").collect())
    return [Run(**row.asDict()) for row in rows]


def existing_tables(lake: Lake, tables: Iterable[str]) -> list[str]:
    return [table for table in tables if lake.spark.catalog.tableExists(lake.name(table))]


def publications(lake: Lake, table: str) -> list[tuple[datetime, int]]:
    """When each version of a table became the one readers see, oldest first."""
    return [(row.made_current_at, row.snapshot_id)
            for row in lake.spark.table(f"{lake.name(table)}.history")
            .orderBy("made_current_at").collect()]


def tables_changed_by(lake: Lake, run: Run, runs: list[Run]) -> list[str]:
    """Tables whose visible version changed after the run started and before the next did."""
    next_start = min((other.started for other in runs if other.started > run.started),
                     default=datetime.max)
    return [table for table in existing_tables(lake, RESULT_TABLES)
            if any(run.started <= when < next_start for when, _ in publications(lake, table))]


def half_published(lake: Lake) -> dict[str, list[str]]:
    """Unfinished runs that had begun to publish, with the tables they changed.

    A later rebuild, a rollback or the same job run again settles it.
    """
    runs = list_runs(lake)

    def is_settled(run: Run) -> bool:
        return any(later.status == "published" and later.started > run.started
                   and (later.job in JOBS_THAT_SET_EVERY_TABLE
                        or (later.job, later.detail) == (run.job, run.detail))
                   for later in runs)

    changed = {run.run_id: tables_changed_by(lake, run, runs)
               for run in runs if run.is_unfinished and not is_settled(run)}
    return {run_id: tables for run_id, tables in changed.items() if tables}


def has_draft(lake: Lake, table: str) -> bool:
    return lake.spark.table(f"{lake.name(table)}.refs").filter(F.col("name") == DRAFT).count() > 0


def abandoned_versions(lake: Lake, table: str) -> list[int]:
    """Versions that were never published and that no tag or draft leads to."""
    parent_of = {row.snapshot_id: row.parent_id for row in
                 lake.spark.table(f"{lake.name(table)}.snapshots").collect()}
    in_use = {version for _, version in publications(lake, table)}
    refs = lake.spark.table(f"{lake.name(table)}.refs")
    for ref in refs.filter(F.col("name") != DRAFT).collect():
        version = ref.snapshot_id
        while version in parent_of:
            in_use.add(version)
            version = parent_of[version]
    return sorted(parent_of.keys() - in_use)


def iceberg_table(lake: Lake, table: str):
    return lake.spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        lake.spark._jsparkSession, lake.name(table))


def uncommitted_files(lake: Lake, table: str) -> list[Path]:
    """Data files on disk that no version of the table knows, as a killed write leaves."""
    folder = Path(iceberg_table(lake, table).location().removeprefix("file:")) / "data"
    known = {row.file_path.removeprefix("file:") for row in
             lake.spark.table(f"{lake.name(table)}.all_files").select("file_path").collect()}
    return sorted(path for path in folder.rglob("*.parquet")
                  if not path.name.startswith(".") and str(path) not in known)


def remove_leftovers(lake: Lake, table: str) -> None:
    """Drop the draft, its versions and any file no version uses. Published versions stay."""
    if has_draft(lake, table):
        lake.spark.sql(f"ALTER TABLE {lake.name(table)} DROP BRANCH {DRAFT}")
        logger.info("%s: draft dropped", table)
    versions = abandoned_versions(lake, table)
    if versions:
        # The early date keeps Iceberg from also expiring old published versions.
        lake.spark.sql(f"CALL {CATALOG}.system.expire_snapshots("
                       f"table => '{lake.namespace}.{table}',"
                       f" snapshot_ids => ARRAY({', '.join(map(str, versions))}),"
                       f" older_than => TIMESTAMP '1970-01-01 00:00:00')")
        logger.info("%s: %s unpublished version(s) removed", table, len(versions))
    files = uncommitted_files(lake, table)
    if files:
        # Iceberg's SQL procedure refuses files under a day old, to protect writes
        # still in progress. Here the caller has made sure there are none.
        (lake.spark._jvm.org.apache.iceberg.spark.actions.SparkActions
         .get(lake.spark._jsparkSession).deleteOrphanFiles(iceberg_table(lake, table))
         .olderThan(lake.spark._jvm.System.currentTimeMillis()).execute())
        logger.info("%s: %s unfinished file(s) removed", table, len(files))


def clean(lake: Lake) -> None:
    """Remove what unfinished runs left. Refuses while readers see a half-published run."""
    exposed = half_published(lake)
    if exposed:
        raise RecoveryError("Unfinished runs had begun to publish", [
            f"{run_id} changed {', '.join(tables)}: run the job again or roll back first"
            for run_id, tables in exposed.items()])
    for table in existing_tables(lake, DEFINITIONS):
        remove_leftovers(lake, table)
    for run in list_runs(lake):
        if run.is_unfinished:
            log_status(lake, run.run_id, "abandoned", "leftovers removed")


def roll_back(lake: Lake, run_id: str) -> None:
    """Return every rebuilt table to the version readers saw when a run had published."""
    run = next((run for run in list_runs(lake) if run.run_id == run_id), None)
    if run is None or run.status != "published":
        raise RecoveryError(f"Run {run_id}", ["not a published run, see the status command"])
    targets = {}
    for table in REBUILT_TABLES:
        versions = [version for when, version in publications(lake, table) if when <= run.ended]
        if not versions:
            raise RecoveryError(f"Run {run_id}", [f"its version of {table} no longer exists"])
        targets[table] = versions[-1]
    for table, version in targets.items():
        if publications(lake, table)[-1][1] != version:
            lake.spark.sql(f"CALL {CATALOG}.system.set_current_snapshot("
                           f"'{lake.namespace}.{table}', {version})")
            logger.info("%s: back to version %s", table, version)


def describe(lake: Lake) -> tuple[list[str], list[str]]:
    """What readers see now, and what needs attention."""
    facts, problems = [], []
    for run in list_runs(lake)[-5:]:
        facts.append(f"run {run.run_id} ({run.detail}): {run.status}")
    for table in existing_tables(lake, RESULT_TABLES):
        published = publications(lake, table)
        if published:
            when, version = published[-1]
            facts.append(f"{table}: {lake.read(table).count():,} rows,"
                         f" version {version} published {when:%Y-%m-%d %H:%M:%S} UTC")
    purchases = lake.read(EVENTS).filter("event_type = 'purchase'").count()
    lines = lake.read(ORDER_LINES).count()
    if purchases != lines:
        problems.append(f"{purchases:,} purchase events but {lines:,} order lines")
    exposed = half_published(lake)
    for run in list_runs(lake):
        if run.run_id in exposed:
            problems.append(f"{run.run_id} did not finish and changed what readers see in"
                            f" {', '.join(exposed[run.run_id])}")
        elif run.is_unfinished:
            problems.append(f"{run.run_id} did not finish, readers saw none of it")
    for table in existing_tables(lake, DEFINITIONS):
        left = {"draft": int(has_draft(lake, table)),
                "unpublished version(s)": len(abandoned_versions(lake, table)),
                "unfinished file(s)": len(uncommitted_files(lake, table))}
        if any(left.values()):
            problems.append(f"{table} has leftovers: " + ", ".join(
                f"{count} {name}" for name, count in left.items() if count))
    return facts, problems
