#!/usr/bin/env bash
# Run the analyst's unchanged Pandas script at one scale inside the 2 GB
# "laptop" container, and append the result to evidence/pandas_baseline.csv.
#
#   work/benchmarks/pandas_baseline.sh SCALE [ATTEMPTS]
#   work/benchmarks/pandas_baseline.sh 0.04 3
#
# Run it on the host, with the lab containers up.
set -euo pipefail

if [[ $# -lt 1 || ! $1 =~ ^[0-9]+(\.[0-9]+)?$ || ! ${2:-1} =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: $0 SCALE [ATTEMPTS], for example: $0 0.04 3" >&2
  exit 2
fi
scale=$1
attempts=${2:-1}

work_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
results="$work_dir/evidence/pandas_baseline.csv"
container=kk-pandas-baseline
cd "$work_dir/../Resources"

# The small and full exports already exist under their own names.
case $scale in
  0.02) dataset=dev ;;
  1 | 1.0) dataset=history ;;
  *) dataset="scale_${scale/./_}" ;;
esac

if ! docker compose exec -T spark test -f "/home/jovyan/data/$dataset/corrections/finance_corrections.csv"; then
  echo "generating $dataset"
  docker compose exec -T spark bash -c \
    "python /home/jovyan/tools/generate_history.py --cohort \"\$COHORT\" --out /home/jovyan/data/$dataset --scale $scale" \
    2>&1 | tail -1
fi

# VmHWM is the kernel's high-water mark for the process, so a spike between two
# samples still counts. A killed process can grow after the last sample, so for
# a failed run the true peak is the container's limit.
sample_peak_kib() {
  # Match the line exactly: docker prints its own errors here as a container stops.
  docker exec "$container" cat /proc/1/status 2>/dev/null | awk '/^VmHWM:/ {print $2}' || true
}

if [[ ! -f $results ]]; then
  echo "run_at_utc,scale,attempt,seconds,last_sampled_peak_mib,exit_code,oom_killed,events_loaded,order_lines_loaded,last_message" > "$results"
fi

earlier_attempts=$(awk -F, -v scale="$scale" '$2 == scale' "$results" | wc -l)
for ((attempt = earlier_attempts + 1; attempt <= earlier_attempts + attempts; attempt++)); do
  docker rm -f "$container" > /dev/null 2>&1 || true
  started_at=$(date -u +%Y-%m-%dT%H:%MZ)
  BASELINE_DATASET=$dataset docker compose --profile baseline run -d --name "$container" pandas > /dev/null 2>&1

  peak_kib=0
  while [[ $(docker inspect -f '{{.State.Running}}' "$container") == true ]]; do
    sample=$(sample_peak_kib)
    if [[ -n $sample ]]; then peak_kib=$sample; fi
    sleep 0.2
  done

  read -r exit_code oom_killed began ended < <(docker inspect \
    -f '{{.State.ExitCode}} {{.State.OOMKilled}} {{.State.StartedAt}} {{.State.FinishedAt}}' "$container")
  seconds=$(($(date -d "$ended" +%s) - $(date -d "$began" +%s)))
  log=$(docker logs "$container" 2>&1)
  # Example line: "loaded 2,165,073 events and 106,023 order lines in 80s"
  loaded=$(sed -nE 's/^loaded ([0-9,]+) events and ([0-9,]+) order lines.*/\1 \2/p' <<< "$log" | tr -d ,)
  read -r events order_lines <<< "${loaded:-unknown unknown}"
  last_message=$(tail -1 <<< "$log" | tr -d ',"' | sed 's|/home/jovyan/||g')

  echo "$started_at,$scale,$attempt,$seconds,$((peak_kib / 1024)),$exit_code,$oom_killed,$events,$order_lines,$last_message" | tee -a "$results"
  docker rm "$container" > /dev/null
  rm -f "$work_dir/baseline_report.csv"
done
