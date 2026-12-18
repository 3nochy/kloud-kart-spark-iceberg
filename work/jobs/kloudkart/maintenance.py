"""Keep the curated tables small: merge small files, drop old versions, remove stray files.

Old versions are what rollback and the auditor's figures use, so the rule is per run,
not per day: every version that one of the last few runs left readers with stays,
as do the tagged ones. Everything older goes, with the files only it used.
"""

from dataclasses import dataclass
from pathlib import Path

from kloudkart.recovery import RESULT_TABLES, Run, existing_tables, list_runs, publications
from kloudkart.runs import logger
from kloudkart.tables import CATALOG, DEFINITIONS, EVENTS, Lake

MIB = 1024 ** 2
# Files under this size are merged with others in their partition. The curated layout
# writes files of 4 to 20 MiB, so only stray small writes fall below it.
SMALL_FILE_BYTES = MIB
# Old table descriptions kept on disk; each commit writes a new one.
DESCRIPTIONS_KEPT = 20


@dataclass(frozen=True)
class Footprint:
    versions: int
    live_files: int
    small_files: int
    disk_files: int
    disk_mib: float
    descriptions: int

    def __str__(self) -> str:
        return (f"{self.versions} versions, {self.live_files} live files"
                f" ({self.small_files} small), {self.disk_files} files using"
                f" {self.disk_mib:,.0f} MiB on disk, {self.descriptions} metadata files")


def footprint(lake: Lake, table: str) -> Footprint:
    name = lake.name(table)
    live, small = lake.spark.sql(f"""SELECT count(*), count_if(file_size_in_bytes
        < {SMALL_FILE_BYTES}) FROM {name}.files""").first()
    folder = Path(lake.iceberg_table(table).location().removeprefix("file:"))
    on_disk = [path for path in (folder / "data").rglob("*.parquet")]
    return Footprint(
        versions=lake.spark.table(f"{name}.snapshots").count(), live_files=live,
        small_files=small, disk_files=len(on_disk),
        disk_mib=sum(path.stat().st_size for path in on_disk) / MIB,
        descriptions=sum(1 for _ in (folder / "metadata").iterdir()))


def merge_small_files(lake: Lake, table: str) -> int:
    """Merge small files that share a partition. Events stay sorted by time."""
    order = ("strategy => 'sort', sort_order => 'event_ts, event_id',"
             if table == EVENTS else "strategy => 'binpack',")
    result = lake.spark.sql(f"""CALL {CATALOG}.system.rewrite_data_files(
        table => '{lake.namespace}.{table}', {order}
        options => map('min-input-files', '2',
                       'min-file-size-bytes', '{SMALL_FILE_BYTES}'))""").first()
    return result.rewritten_data_files_count


def versions_needed(lake: Lake, table: str, runs: list[Run]) -> set[int]:
    """The current version, and the one readers had when each of these runs ended."""
    published = publications(lake, table)
    needed = {published[-1][1]} if published else set()
    if table in RESULT_TABLES:
        for run in runs:
            earlier = [version for when, version in published if when <= run.ended]
            needed.update(earlier[-1:])
    return needed


def drop_old_versions(lake: Lake, table: str, keep: set[int]) -> int:
    """Expire every version not kept and not tagged, and delete the files only they used."""
    name = lake.name(table)
    tagged = {row.snapshot_id for row in lake.spark.table(f"{name}.refs").collect()}
    old = sorted({row.snapshot_id for row in lake.spark.table(f"{name}.snapshots").collect()}
                 - keep - tagged)
    if old:
        # The early date keeps Iceberg from also applying its own age rule.
        lake.spark.sql(f"CALL {CATALOG}.system.expire_snapshots("
                       f"table => '{lake.namespace}.{table}',"
                       f" snapshot_ids => ARRAY({', '.join(map(str, old))}),"
                       f" older_than => TIMESTAMP '1970-01-01 00:00:00')")
    return len(old)


def remove_stray_files(lake: Lake, table: str, older_than_hours: float) -> int:
    """Delete files in the table's folder that no version uses, if old enough.

    A younger file may belong to a write still in progress, so it stays.
    """
    jvm = lake.spark._jvm
    cutoff = jvm.System.currentTimeMillis() - int(older_than_hours * 3_600_000)
    result = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(lake.spark._jsparkSession)
              .deleteOrphanFiles(lake.iceberg_table(table)).olderThan(cutoff).execute())
    return sum(1 for _ in result.orphanFileLocations())


def limit_descriptions(lake: Lake, table: str) -> None:
    """Let Iceberg delete old metadata files after each commit, keeping the last 20."""
    properties = lake.iceberg_table(table).properties()
    if properties.get("write.metadata.previous-versions-max") == str(DESCRIPTIONS_KEPT):
        return
    lake.spark.sql(f"""ALTER TABLE {lake.name(table)} SET TBLPROPERTIES (
        'write.metadata.delete-after-commit.enabled' = 'true',
        'write.metadata.previous-versions-max' = '{DESCRIPTIONS_KEPT}')""")


def maintain(lake: Lake, keep_runs: int, stray_hours: float) -> None:
    runs = [run for run in list_runs(lake) if run.status == "published" and run.job != "maintain"]
    kept_runs = runs[-keep_runs:]
    logger.info("keeping what %s needs", ", ".join(run.run_id for run in kept_runs))
    for table in existing_tables(lake, DEFINITIONS):
        before = footprint(lake, table)
        limit_descriptions(lake, table)
        merged = merge_small_files(lake, table)
        dropped = drop_old_versions(lake, table, versions_needed(lake, table, kept_runs))
        stray = remove_stray_files(lake, table, stray_hours)
        logger.info("%s: %s small files merged, %s old versions and %s stray files removed",
                    table, merged, dropped, stray)
        logger.info("%s before: %s", table, before)
        logger.info("%s after:  %s", table, footprint(lake, table))
