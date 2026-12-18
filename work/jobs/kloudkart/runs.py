"""What every job shares: starting Spark, recording how a run ended, and exit codes."""

import argparse
import logging
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from kloudkart.contract import ContractError
from kloudkart.reconcile import Check, ReconciliationError, require_all
from kloudkart.tables import RECONCILIATION, RUN_LOG, Lake

logger = logging.getLogger("kloudkart")


def namespace_argument(value: str) -> str:
    """Accept a namespace only if it is safe to put into table names."""
    if not value.isidentifier():
        raise argparse.ArgumentTypeError("may only use letters, digits and underscores")
    return value


def log_status(lake: Lake, run_id: str, status: str, detail: str) -> None:
    logger.info("%s %s %s", run_id, status, detail)
    (lake.spark.createDataFrame([(run_id, status, datetime.now(timezone.utc), detail)],
                                lake.read(RUN_LOG).schema)
     .writeTo(lake.name(RUN_LOG)).append())


@contextmanager
def recorded_run(lake: Lake, job: str, detail: str) -> Iterator[str]:
    """Record a run in the run log. One with "started" but no "published" did not finish."""
    started = time.monotonic()
    run_id = f"{job}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    log_status(lake, run_id, "started", detail)
    try:
        yield run_id
    except (ContractError, ReconciliationError) as error:
        log_status(lake, run_id, "stopped", str(error))
        raise
    log_status(lake, run_id, "published", f"{time.monotonic() - started:.0f}s")


def record_checks(lake: Lake, run_id: str, checks: list[Check]) -> None:
    """Keep the outcome of every check, then stop the run if any of them failed."""
    for check in checks:
        logger.info("%s", check)
    (lake.spark.createDataFrame([(run_id, check.name, check.expected, check.actual)
                                 for check in checks], lake.read(RECONCILIATION).schema)
     .writeTo(lake.name(RECONCILIATION)).append())
    require_all(checks)


def run_command(name: str, action: Callable[[SparkSession], None]) -> int:
    """Run a job with its own Spark session. Returns 1 if its checks stopped it."""
    logging.basicConfig(stream=sys.stdout, format="%(asctime)s %(levelname)s %(message)s")
    logger.setLevel(logging.INFO)
    spark = (SparkSession.builder.appName(name)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        action(spark)
    except (ContractError, ReconciliationError) as error:
        logger.error("%s", error)
        return 1
    finally:
        spark.stop()
    return 0
