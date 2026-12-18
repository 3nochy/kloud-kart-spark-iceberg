"""Check the curated tables after a failure, clean up, or go back to an earlier run.

    spark-submit recover.py status
    spark-submit recover.py clean
    spark-submit recover.py rollback --to-run rebuild-20261216T190503Z

status changes nothing and exits with 1 if something needs attention. The other
two refuse to start while another job is running. See runbooks/recovery.md.
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from kloudkart import recovery
from kloudkart.contract import ContractError
from kloudkart.recovery import RecoveryError
from kloudkart.runs import logger, namespace_argument, recorded_run, run_command
from kloudkart.tables import Lake

JOB_FOLDER = f"{Path(__file__).resolve().parent}/"


def jobs_running() -> list[str]:
    """Other pipeline jobs in this container, including any whose terminal was closed."""
    found = set()
    for process in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            arguments = process.read_bytes().decode(errors="replace").split("\0")
        except OSError:  # the process ended while we were looking
            continue
        found.update(Path(argument).name for argument in arguments
                     if argument.startswith(JOB_FOLDER) and argument.endswith(".py"))
    return sorted(found - {Path(__file__).name})


def show_status(lake: Lake) -> None:
    facts, problems = recovery.describe(lake)
    for fact in facts:
        logger.info("%s", fact)
    if problems:
        raise RecoveryError("Needs attention", problems)
    logger.info("nothing needs attention")


def run(spark: SparkSession, arguments: argparse.Namespace) -> None:
    lake = Lake(spark, arguments.namespace)
    if not lake.is_built():
        raise ContractError(f"Namespace {lake.namespace}", ["run rebuild_history.py first"])
    if arguments.action == "status":
        show_status(lake)
        return
    running = jobs_running()
    if running:
        raise RecoveryError("Another job is running", running)
    if arguments.action == "clean":
        recovery.clean(lake)
        show_status(lake)
        return
    with recorded_run(lake, "rollback", f"to {arguments.to_run}"):
        recovery.roll_back(lake, arguments.to_run)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("action", choices=["status", "clean", "rollback"])
    parser.add_argument("--to-run", help="published run to go back to, for rollback")
    parser.add_argument("--namespace", default="curated", type=namespace_argument,
                        help="where the tables are")
    arguments = parser.parse_args()
    if (arguments.action == "rollback") != bool(arguments.to_run):
        parser.error("--to-run is needed for rollback, and only for rollback")
    return arguments


def main() -> int:
    arguments = parse_arguments()
    return run_command("recover", lambda spark: run(spark, arguments))


if __name__ == "__main__":
    sys.exit(main())
