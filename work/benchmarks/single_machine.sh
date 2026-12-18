#!/usr/bin/env bash
# Compare Spark with DuckDB at today's volume and at triple, under the lab's limits.
# Results are appended to evidence/single_machine.txt.
#
#   work/benchmarks/single_machine.sh
#
# Run it on the host, with the lab containers up and nothing else running.
# It takes about four and a half hours, and 7 GB of disk for the triple export.
# Keep the computer awake: sleep would spoil the timings.
set -uo pipefail
work_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
results="$work_dir/evidence/single_machine.txt"
cd "$work_dir/../Resources" || exit 1
data=/home/jovyan/data jobs=/home/jovyan/work/jobs bench=/home/jovyan/work/benchmarks

log() { echo "$*" | tee -a "$results"; }
in_spark() { docker compose exec -T -e PYTHONPATH=$jobs spark "$@" 2>/dev/null </dev/null; }
record() {  # record LABEL COMMAND...: keep its output and how it ended
  local label=$1 output status
  shift
  output=$("$@")
  status=$?
  log "[$label] exit $status"
  log "$output"
}
workstation() { in_spark bash $bench/duckdb.sh "$@" --out /tmp/duck; }
laptop() {
  docker compose --profile baseline run --rm -T --entrypoint bash pandas $bench/duckdb.sh \
    "$@" --out /tmp/duck --threads 2 --memory 1200MB 2>/dev/null </dev/null
}

in_spark test -d $data/triple ||
  record "make triple export" in_spark python $bench/make_triple.py $data/history $data/triple
for dataset in history triple; do
  for _ in 1 2 3; do
    record "duckdb, 4 CPUs 6 GB" workstation report --data $data/$dataset
    record "duckdb, 4 CPUs 6 GB" workstation rebuild --data $data/$dataset
    record "duckdb, 2 CPUs 2 GB" laptop report --data $data/$dataset
  done
  record "duckdb, 2 CPUs 2 GB" laptop rebuild --data $data/$dataset
done
for _ in 1 2 3; do
  record "spark, 4 CPUs 6 GB" in_spark spark-submit $bench/analyst_report_spark.py \
    --data $data/triple --compare /tmp/duck/report.csv
done
record "spark, 4 CPUs 6 GB" in_spark spark-submit $jobs/rebuild_history.py \
  --data $data/triple --namespace triple
record "same tables at triple?" in_spark spark-submit $bench/compare_duckdb.py \
  --duckdb /tmp/duck --namespace triple
# The speed of the machine drifts, so repeat today's volume next to the runs at triple.
record "duckdb, 4 CPUs 6 GB" workstation rebuild --data $data/history
record "spark, 4 CPUs 6 GB" in_spark spark-submit $jobs/rebuild_history.py \
  --data $data/history --namespace control
record "same tables today?" in_spark spark-submit $bench/compare_duckdb.py \
  --duckdb /tmp/duck --namespace control
for month in 2026-03 2025-08 2025-12; do
  record "month at triple, $month" in_spark spark-submit $jobs/reprocess_month.py \
    --data $data/triple --month $month --namespace triple
done
