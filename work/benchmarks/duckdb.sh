#!/usr/bin/env bash
# Run duckdb_history.py inside either lab container, for example:
#   docker compose exec -T spark bash /home/jovyan/work/benchmarks/duckdb.sh \
#       report --data /home/jovyan/data/history --out /tmp/duck
# On the laptop's 2 CPUs and 2 GB:
#   docker compose --profile baseline run --rm --entrypoint bash pandas \
#       /home/jovyan/work/benchmarks/duckdb.sh report --data /home/jovyan/data/history \
#       --out /tmp/duck --threads 2 --memory 1200MB
set -euo pipefail
benchmarks=$(dirname "${BASH_SOURCE[0]}")
pip install --quiet --disable-pip-version-check -r "$benchmarks/requirements.txt"
# The cleaning rules are imported from the pipeline, which imports pyspark.
py4j=$(ls "$SPARK_HOME"/python/lib/py4j-*-src.zip)
export PYTHONPATH="$SPARK_HOME/python:$py4j:$benchmarks/../jobs"
export PYTHONDONTWRITEBYTECODE=1
exec python "$benchmarks/duckdb_history.py" "$@"
