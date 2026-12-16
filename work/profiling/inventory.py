"""Inventory a raw export: files, rows, sizes and every distinct column layout.

Reads only Parquet footers and CSV files, and never writes to the export.

    python inventory.py --data /home/jovyan/data/history
"""

import argparse
import csv
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

BYTES_PER_KIB = 1024
BYTES_PER_MIB = 1024 * 1024


@dataclass
class LayoutGroup:
    """Files of one source that share exactly the same columns and types."""

    rows: int = 0
    sizes: list[int] = field(default_factory=list)
    folders: set[str] = field(default_factory=set)
    compressions: set[str] = field(default_factory=set)

    def add(self, path: Path, folder: str, metadata: pq.FileMetaData) -> None:
        self.rows += metadata.num_rows
        self.sizes.append(path.stat().st_size)
        self.folders.add(folder)
        if metadata.num_row_groups:
            self.compressions.add(metadata.row_group(0).column(0).compression)


def column_layout(parquet_file: pq.ParquetFile) -> tuple[str, ...]:
    return tuple(f"{column.name}: {column.type}" for column in parquet_file.schema_arrow)


def collect_layouts(data: Path) -> dict[str, dict[tuple[str, ...], LayoutGroup]]:
    """Group every Parquet file by source folder, then by column layout."""
    layouts = defaultdict(lambda: defaultdict(LayoutGroup))
    for path in sorted(data.rglob("*.parquet")):
        relative_path = path.relative_to(data)
        with pq.ParquetFile(path) as parquet_file:
            group = layouts[relative_path.parts[0]][column_layout(parquet_file)]
            group.add(path, str(relative_path.parent), parquet_file.metadata)
    return layouts


def print_parquet_sources(data: Path) -> None:
    for source, groups in collect_layouts(data).items():
        print(f"\n== {source}: {len(groups)} column layout(s)")
        for number, (columns, group) in enumerate(groups.items(), start=1):
            sizes = sorted(group.sizes)
            print(f"\n  layout {number}: {len(sizes):,} files, {group.rows:,} rows, "
                  f"{sum(sizes) / BYTES_PER_MIB:,.1f} MiB, "
                  f"compression {', '.join(sorted(group.compressions))}")
            print(f"    file size KiB: smallest {sizes[0] / BYTES_PER_KIB:,.1f}, "
                  f"median {sizes[len(sizes) // 2] / BYTES_PER_KIB:,.1f}, "
                  f"largest {sizes[-1] / BYTES_PER_KIB:,.1f}")
            print(f"    folders: {len(group.folders):,}, "
                  f"from {min(group.folders)} to {max(group.folders)}")
            for column in columns:
                print(f"      {column}")


def print_csv_sources(data: Path) -> None:
    for path in sorted(data.rglob("*.csv")):
        with path.open(newline="", encoding="utf-8") as csv_file:
            reader = csv.reader(csv_file)
            header = next(reader, [])
            row_count = sum(1 for _ in reader)
        print(f"\n== {path.relative_to(data)}: {row_count:,} rows")
        print(f"      {', '.join(header)}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True, help="export folder to read")
    data = parser.parse_args().data
    if not data.is_dir():
        parser.error(f"{data} is not a folder")

    print(f"inventory of {data.name}, {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC")
    print_parquet_sources(data)
    print_csv_sources(data)
    return 0


if __name__ == "__main__":
    sys.exit(main())
