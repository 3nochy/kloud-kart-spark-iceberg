"""Merge small files, drop old table versions and remove stray files, then report the effect.

    spark-submit maintain_tables.py [--keep-runs 3] [--stray-hours 24]

After it, a rollback can go back to any of the last --keep-runs published runs, and
the audit tags still read as before. It refuses to start while another job is
running, a run is unfinished or a draft is open, because it could delete their files.
"""

import argparse
import sys

from pyspark.sql import SparkSession

from kloudkart import recovery
from kloudkart.contract import ContractError
from kloudkart.maintenance import maintain
from kloudkart.recovery import RecoveryError, existing_tables
from kloudkart.runs import namespace_argument, recorded_run, run_command
from kloudkart.tables import DEFINITIONS, Lake
from recover import jobs_running


def run(spark: SparkSession, namespace: str, keep_runs: int, stray_hours: float) -> None:
    lake = Lake(spark, namespace)
    if not lake.is_built():
        raise ContractError(f"Namespace {namespace}", ["run rebuild_history.py first"])
    running = [job for job in jobs_running() if job != "maintain_tables.py"]
    if running:
        raise RecoveryError("Another job is running", running)
    # Stray files and unpublished versions are what this job removes. A run that did
    # not finish, or a draft, may still be wanted, so those need a person first.
    unfinished = [f"{other.run_id} did not finish" for other in recovery.list_runs(lake)
                  if other.is_unfinished]
    drafts = [f"{table} has a draft" for table in existing_tables(lake, DEFINITIONS)
              if recovery.has_draft(lake, table)]
    if unfinished or drafts:
        raise RecoveryError("Fix these first, see runbooks/recovery.md", unfinished + drafts)
    with recorded_run(lake, "maintain", f"keep {keep_runs} runs"):
        maintain(lake, keep_runs, stray_hours)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--keep-runs", type=int, default=3,
                        help="published runs a rollback can still go back to")
    parser.add_argument("--stray-hours", type=float, default=24,
                        help="leave unused files younger than this, a write may own them")
    parser.add_argument("--namespace", default="curated", type=namespace_argument,
                        help="where the tables are")
    arguments = parser.parse_args()
    if arguments.keep_runs < 1:
        parser.error("--keep-runs must be at least 1")
    if arguments.stray_hours < 1:
        parser.error("--stray-hours must be at least 1, to spare writes in progress")
    return arguments


def main() -> int:
    arguments = parse_arguments()
    return run_command("maintain_tables", lambda spark: run(
        spark, arguments.namespace, arguments.keep_runs, arguments.stray_hours))


if __name__ == "__main__":
    sys.exit(main())
