"""Make an export with three times the traffic of another one.

    python make_triple.py /home/jovyan/data/history /home/jovyan/data/triple

The lab's generator stops at twice the volume, so every events and orders file is
copied twice more with new event, session and order ids. Times, products and
customers stay the same, so every day and every promotion is three times as busy.
"""

import argparse
import shutil
import sys
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

EXTRA_COPIES = ("x2", "x3")
IDS = ("event_id", "session_id", "order_id")


def copy_file(source: Path, target: Path, relative: Path) -> None:
    """Keep the original file and add two beside it. Empty ids stay empty."""
    (target / relative).parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source / relative, target / relative)
    original = pq.ParquetFile(source / relative)
    codec = original.metadata.row_group(0).column(0).compression
    table = original.read()
    for copy in EXTRA_COPIES:
        changed = table
        for name in set(IDS) & set(table.column_names):
            changed = changed.set_column(changed.column_names.index(name), name,
                                         pc.binary_join_element_wise(table[name], copy, "-"))
        pq.write_table(changed, (target / relative).with_stem(f"{relative.stem}-{copy}"),
                       compression=codec)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", type=Path)
    parser.add_argument("target", type=Path)
    arguments = parser.parse_args()
    if arguments.target.exists():
        parser.error(f"{arguments.target} already exists")
    for folder in ("reference", "corrections"):
        shutil.copytree(arguments.source / folder, arguments.target / folder)
    files = [path.relative_to(arguments.source) for folder in ("clickstream", "orders")
             for path in (arguments.source / folder).rglob("*.parquet")]
    with ProcessPoolExecutor(2) as workers:
        list(workers.map(partial(copy_file, arguments.source, arguments.target), files,
                         chunksize=50))
    print(f"{len(files):,} files became {len(files) * (1 + len(EXTRA_COPIES)):,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
