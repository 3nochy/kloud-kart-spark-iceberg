"""Show where the analyst's script spends its memory: events held in Pandas.

Loads one export's events the way her script does, then reports the memory of
each column and how far joining the files raises the peak.

    python pandas_event_memory.py --data /home/jovyan/data/dev
"""

import argparse
import resource
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

KIB_PER_MIB = 1024
BYTES_PER_MIB = 1024 * 1024


def peak_memory_mib() -> float:
    """Highest memory this process has used so far; Linux reports it in KiB."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / KIB_PER_MIB


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True, help="export folder to read")
    data = parser.parse_args().data
    files = sorted((data / "clickstream").rglob("*.parquet"))
    if not files:
        parser.error(f"no event files under {data}")

    print(f"event memory of {data.name}, {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC, "
          f"pandas {pd.__version__}")
    print(f"peak before loading: {peak_memory_mib():,.0f} MiB")
    frames = [pd.read_parquet(file) for file in files]
    print(f"peak after reading {len(files):,} files: {peak_memory_mib():,.0f} MiB")
    events = pd.concat(frames, ignore_index=True)
    print(f"peak after joining them: {peak_memory_mib():,.0f} MiB")

    column_bytes = events.memory_usage(deep=True, index=False)
    disk_bytes = sum(file.stat().st_size for file in files)
    print(f"\n{len(events):,} events: {disk_bytes / BYTES_PER_MIB:,.0f} MiB on disk, "
          f"{column_bytes.sum() / BYTES_PER_MIB:,.0f} MiB in memory, "
          f"{column_bytes.sum() / len(events):,.0f} bytes per event")
    for name, size in column_bytes.sort_values(ascending=False).items():
        print(f"  {name:<14} {str(events[name].dtype):<20} {size / BYTES_PER_MIB:>7,.1f} MiB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
