#!/usr/bin/env bash
# Run every setting in the tuning table of runtime_report.md, one after another:
#   docker compose exec -T spark bash /home/jovyan/work/benchmarks/tune_events.sh
# Takes about 70 minutes on the full history. Nothing else may run meanwhile.
set -euo pipefail
export PYTHONPATH=/home/jovyan/work/jobs
benchmarks=$(dirname "${BASH_SOURCE[0]}")
while read -r settings; do
    # shellcheck disable=SC2086
    spark-submit "$benchmarks/tune_events.py" $settings 2>/dev/null </dev/null
done <<'SETTINGS'
--method two-shuffles
--method two-shuffles --shuffle-partitions 800
--method two-shuffles --aqe off
--method one-shuffle
--method one-shuffle --aqe off
--method one-shuffle
SETTINGS
