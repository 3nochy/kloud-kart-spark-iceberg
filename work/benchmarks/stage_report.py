"""Summarise a finished Spark job's stages from its event log, as the Spark UI shows them.

    python stage_report.py local-1797447894420 [--min-seconds 5]

Skew is the slowest task's time, and the largest task's bytes, against the median task.
"""

import argparse
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import pyarrow as pa

EVENT_LOGS = Path("/home/jovyan/lake/spark-events")
MIB = 1024 ** 2


def read_events(app_id: str):
    for path in sorted((EVENT_LOGS / f"eventlog_v2_{app_id}").glob("events_*")):
        with pa.CompressedInputStream(pa.OSFile(str(path)), "zstd") as stream:
            text = stream.read().decode("utf-8")
        yield from map(json.loads, text.splitlines())


def task_figures(event: dict) -> dict[str, float]:
    metrics = event["Task Metrics"]
    read, written = metrics["Shuffle Read Metrics"], metrics["Shuffle Write Metrics"]
    info = event["Task Info"]
    figures = {
        "seconds": (info["Finish Time"] - info["Launch Time"]) / 1000,
        "gc": metrics["JVM GC Time"] / 1000,
        "input": metrics["Input Metrics"]["Bytes Read"] / MIB,
        "output": metrics["Output Metrics"]["Bytes Written"] / MIB,
        "shuffle_read": (read["Remote Bytes Read"] + read["Local Bytes Read"]) / MIB,
        "shuffle_write": written["Shuffle Bytes Written"] / MIB,
        "spill": metrics["Disk Bytes Spilled"] / MIB,
    }
    figures["handled"] = figures["input"] + figures["shuffle_read"]
    return figures


def times_median(values: list[float]) -> str:
    middle = statistics.median(values)
    return f"{max(values) / middle:.1f}x" if middle > 0 else "-"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("app_id")
    parser.add_argument("--min-seconds", type=float, default=5, help="hide shorter stages")
    arguments = parser.parse_args()

    tasks, stages, span = defaultdict(list), {}, [None, None]
    for event in read_events(arguments.app_id):
        kind = event["Event"]
        if kind == "SparkListenerApplicationStart":
            span[0] = event["Timestamp"]
            print(f"{event['App Name']} {event['App ID']}")
        elif kind == "SparkListenerApplicationEnd":
            span[1] = event["Timestamp"]
        elif kind == "SparkListenerExecutorAdded":
            print(f"task slots: {event['Executor Info']['Total Cores']}")
        elif kind == "SparkListenerTaskEnd" and event.get("Task Metrics"):
            tasks[event["Stage ID"]].append(task_figures(event))
        elif kind == "SparkListenerStageCompleted":
            stages[event["Stage Info"]["Stage ID"]] = event["Stage Info"]
    if all(span):
        print(f"Spark session: {(span[1] - span[0]) / 1000:.0f} s")
    print("\nMiB unless stated. Spill is bytes written to disk.")
    print(f"{'stage':>5} {'start':>6} {'secs':>5} {'tasks':>5} {'input':>7} {'shuf in':>7}"
          f" {'shuf out':>8} {'spill':>7} {'output':>7} {'gc s':>5} {'median s':>8}"
          f" {'slowest':>7} {'largest':>7}  where")
    totals = defaultdict(float)
    for stage_id, stage in sorted(stages.items()):
        figures = tasks[stage_id]
        if not figures:
            continue
        total = {name: sum(task[name] for task in figures) for name in figures[0]}
        for name, value in total.items():
            totals[name] += value
        seconds = (stage["Completion Time"] - stage["Submission Time"]) / 1000
        if seconds < arguments.min_seconds:
            continue
        durations = [task["seconds"] for task in figures]
        print(f"{stage_id:>5} {(stage['Submission Time'] - span[0]) / 1000:>6.0f} {seconds:>5.0f}"
              f" {len(figures):>5} {total['input']:>7.0f} {total['shuffle_read']:>7.0f}"
              f" {total['shuffle_write']:>8.0f} {total['spill']:>7.0f} {total['output']:>7.0f}"
              f" {total['gc']:>5.0f} {statistics.median(durations):>8.2f}"
              f" {times_median(durations):>7}"
              f" {times_median([task['handled'] for task in figures]):>7}"
              f"  {stage['Stage Name'].split(' at ')[0]}")
    print(f"all stages: input {totals['input']:,.0f},"
          f" shuffle written {totals['shuffle_write']:,.0f},"
          f" spill {totals['spill']:,.0f}, task time {totals['seconds']:,.0f} s,"
          f" of which GC {totals['gc']:,.0f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
