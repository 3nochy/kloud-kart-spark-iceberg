"""Helpers shared by the Spark profiling scripts."""

import argparse
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

MAX_ROWS_SHOWN = 60


def parse_data_folder(description: str) -> Path:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--data", type=Path, required=True, help="export folder to read")
    data = parser.parse_args().data
    if not data.is_dir():
        parser.error(f"{data} is not a folder")
    return data


def start_session(name: str, data: Path) -> SparkSession:
    """Start Spark on UTC, so the machine's own time zone can't shift a timestamp."""
    spark = (SparkSession.builder.appName(name)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"{name} of {data.name}, {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC")
    return spark


def show(title: str, frame: DataFrame) -> None:
    print(f"\n== {title}", flush=True)
    frame.show(MAX_ROWS_SHOWN, truncate=False)
