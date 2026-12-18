"""Check that DuckDB's rebuild and the Spark rebuild gave the same tables.

    spark-submit compare_duckdb.py --duckdb /tmp/duck --namespace curated

Every column of every row goes into the fingerprint, whatever order rows are in.
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.tables import EVENTS, ORDER_LINES, Lake


def fingerprint(rows: DataFrame) -> tuple[int, int]:
    row_hash = F.xxhash64(*rows.columns).cast("decimal(38, 0)")
    return tuple(rows.agg(F.count("*"), F.sum(row_hash)).first())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--duckdb", type=Path, required=True, help="folder it wrote to")
    parser.add_argument("--namespace", default="curated")
    arguments = parser.parse_args()
    spark = (SparkSession.builder.appName("compare_duckdb")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    same = True
    for table, files in ((EVENTS, "events"), (ORDER_LINES, "order_lines.parquet")):
        published = Lake(spark, arguments.namespace).read(table)
        theirs = spark.read.schema(published.schema).parquet(str(arguments.duckdb / files))
        ours, duckdb = fingerprint(published), fingerprint(theirs)
        same = same and ours == duckdb
        print(f"{arguments.namespace}.{table}: Spark {ours[0]:,} rows, DuckDB {duckdb[0]:,} rows,"
              f" {'identical' if ours == duckdb else 'DIFFERENT'}")
    spark.stop()
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
