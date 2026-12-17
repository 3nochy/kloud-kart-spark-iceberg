#!/usr/bin/env bash
# Run the tests inside the spark container:
#   docker compose exec -T spark bash /home/jovyan/work/tests/run.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

pip install --quiet --disable-pip-version-check -r requirements-dev.txt
py4j=$(ls "$SPARK_HOME"/python/lib/py4j-*-src.zip)
export PYTHONPATH="$SPARK_HOME/python:$py4j:$PWD/jobs"
export PYTHONDONTWRITEBYTECODE=1
exec python -m pytest -p no:cacheprovider tests "$@"
