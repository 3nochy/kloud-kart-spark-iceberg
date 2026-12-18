"""The single-machine alternative: the same work in DuckDB, without Spark.

    python duckdb_history.py report  --data /home/jovyan/data/history --out /tmp/duck
    python duckdb_history.py rebuild --data /home/jovyan/data/history --out /tmp/duck

report is the analyst's promotion report, with her logic and its mistakes.
rebuild cleans the events and orders by the pipeline's rules, applies Finance's
corrections and makes the same checks. It writes plain Parquet files, one for
each month, where the Spark job publishes Iceberg tables.
"""

import argparse
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb

from kloudkart import contract
from kloudkart.cleaning import APP_CLOCK_AHEAD, REVENUE_GHS
from kloudkart.months import LATEST_ARRIVAL, Month
from kloudkart.reconcile import MOST_SECONDS_FROM_PURCHASE, Check, require_all
from kloudkart.schemas import CORRECTIONS, PROMOTIONS
from kloudkart.sources import TEXT_CUSTOMER_EXPORTS_FROM

FIRST_MONTH, MONTHS = Month(date(2024, 9, 1)), 26
OLD_FILES, NEW_FILES = "clickstream/year=*/month=*/*.parquet", "clickstream/ingest_date=*/*.parquet"


def file_list(paths: list[Path]) -> str:
    return "[" + ", ".join(f"'{path}'" for path in sorted(paths)) + "]"


def columns_of(layout: str) -> str:
    """Turn a Spark column layout into the form DuckDB's CSV reader takes."""
    pairs = [line.split(" ", 1) for line in
             layout.replace("(12, 2)", "(12;2)").replace("TIMESTAMP_NTZ", "TIMESTAMP")
             .replace("\n", " ").split(",") for line in [line.strip()]]
    return "{" + ", ".join(f"'{name}': '{kind.replace(';', ',')}'" for name, kind in pairs) + "}"


def connect(arguments: argparse.Namespace) -> duckdb.DuckDBPyConnection:
    """Open DuckDB with explicit limits, and load the small reference files."""
    arguments.out.mkdir(parents=True, exist_ok=True)
    db = duckdb.connect()
    db.execute(f"SET threads = {arguments.threads}")
    db.execute(f"SET memory_limit = '{arguments.memory}'")
    db.execute(f"SET temp_directory = '{arguments.out / 'spill'}'")
    db.execute("SET preserve_insertion_order = false")
    db.execute("SET TimeZone = 'UTC'")
    data = arguments.data
    db.execute(f"""CREATE TABLE products AS SELECT product_id, category, list_price_ghs
                   FROM '{data}/reference/products.parquet'""")
    db.execute(f"""CREATE TABLE promotions AS FROM read_csv(
                   '{data}/reference/promotions.csv', header = true,
                   columns = {columns_of(PROMOTIONS)}, timestampformat = '%Y-%m-%d %H:%M')""")
    db.execute(f"""CREATE TABLE corrections AS SELECT DISTINCT * FROM read_csv(
                   '{data}/corrections/finance_corrections.csv', header = true,
                   columns = {columns_of(CORRECTIONS)})""")
    return db


def report(db: duckdb.DuckDBPyConnection, arguments: argparse.Namespace) -> None:
    data = arguments.data
    db.execute("""CREATE TABLE sale_hours AS
        SELECT promo_code, category, unnest(generate_series(
            starts_at_local, ends_at_local - INTERVAL 1 HOUR, INTERVAL 1 HOUR)) AS hour
        FROM promotions""")
    in_sale = "AND (sale_hours.category = 'ALL' OR sale_hours.category = products.category)"
    db.execute(f"""CREATE TABLE shoppers AS
        SELECT promo_code, count_if(event_type = 'page_view') AS views,
               count_if(event_type = 'cart_add') AS cart_adds,
               count_if(event_type = 'purchase') AS purchases
        FROM (SELECT product_id, event_type, event_ts FROM '{data}/{OLD_FILES}' UNION ALL
              SELECT product_id, event_type, event_ts AT TIME ZONE 'UTC'
              FROM '{data}/{NEW_FILES}') AS events
        JOIN sale_hours ON date_trunc('hour', event_ts) = sale_hours.hour
        LEFT JOIN products USING (product_id)
        WHERE true {in_sale} GROUP BY sale_hours.promo_code""")
    db.execute(f"""CREATE TABLE sales AS
        SELECT sale_hours.promo_code, count(DISTINCT order_id) AS orders,
               sum(quantity * unit_price_ghs - discount_ghs) AS revenue_ghs
        FROM read_parquet('{data}/orders/export_date=*/*.parquet', union_by_name = true) AS orders
        JOIN sale_hours ON date_trunc('hour', order_ts) = sale_hours.hour
        LEFT JOIN products USING (product_id)
        WHERE status <> 'cancelled' {in_sale} GROUP BY sale_hours.promo_code""")
    db.execute(f"""COPY (SELECT promo_code, coalesce(views, 0) AS views,
            coalesce(cart_adds, 0) AS cart_adds, coalesce(purchases, 0) AS purchases,
            coalesce(orders, 0) AS orders, coalesce(revenue_ghs, 0) AS revenue_ghs
        FROM promotions LEFT JOIN shoppers USING (promo_code) LEFT JOIN sales USING (promo_code)
        ORDER BY promo_code) TO '{arguments.out}/report.csv' (HEADER)""")


def clean_orders(db: duckdb.DuckDBPyConnection, data: Path) -> None:
    """Newest copy of each line, app clock corrected, Finance's discounts applied."""
    def exports(text_ids: bool) -> str:
        paths = [path for path in (data / "orders").glob("export_date=*/*.parquet")
                 if (path.parent.name.removeprefix("export_date=")
                     >= str(TEXT_CUSTOMER_EXPORTS_FROM)) == text_ids]
        return f"read_parquet({file_list(paths)}, hive_partitioning = true)"

    clock = APP_CLOCK_AHEAD.replace("TIMESTAMP_NTZ", "TIMESTAMP")
    db.execute(f"""CREATE VIEW raw_orders AS
        SELECT * REPLACE (customer_id::VARCHAR AS customer_id) FROM {exports(False)}
        UNION ALL BY NAME SELECT * FROM {exports(True)}""")
    db.execute(f"""CREATE TABLE order_lines AS
        WITH newest AS (
            SELECT * RENAME (order_ts AS recorded_order_ts) FROM raw_orders
            QUALIFY row_number() OVER (PARTITION BY order_id, line_no
                                       ORDER BY exported_at DESC) = 1),
        corrected AS (
            SELECT newest.* REPLACE (
                coalesce(correct_discount_ghs, discount_ghs) AS discount_ghs)
            FROM newest LEFT JOIN corrections USING (order_id, line_no))
        SELECT order_id, line_no,
               nullif(regexp_extract(customer_id, '^C?([0-9]+)$', 1), '')::BIGINT AS customer_id,
               product_id, category, quantity, unit_price_ghs, discount_ghs,
               reason AS correction_reason, {REVENUE_GHS} AS revenue_ghs, promo_code,
               CASE WHEN {clock} THEN recorded_order_ts - INTERVAL 1 HOUR
                    ELSE recorded_order_ts END AS order_ts,
               recorded_order_ts, channel, city, status, export_date
        FROM corrected LEFT JOIN products USING (product_id)""")


def clean_events(db: duckdb.DuckDBPyConnection, data: Path, month: Month, target: Path) -> None:
    """Clean one month of events, reading only the folders it can be in."""
    def in_folders(kind: str, first: date, last: date) -> list[Path]:
        found = []
        for path in (data / "clickstream").glob(f"{kind}/*.parquet"):
            parts = dict(part.split("=") for part in path.parts if "=" in part)
            day = (date.fromisoformat(parts["ingest_date"]) if "ingest_date" in parts
                   else date(int(parts["year"]), int(parts["month"]), 1))
            if first <= day <= last:
                found.append(path)
        return found

    in_month = month.covers("event_ts").replace("TIMESTAMP_NTZ", "TIMESTAMP")
    sources = []
    old = in_folders("year=*/month=*", month.start, month.end)
    new = in_folders("ingest_date=*", month.start, month.end + LATEST_ARRIVAL)
    if old:
        sources.append(f"""
            SELECT event_id, session_id, customer_id, product_id, event_type, event_ts,
                   price_ghs::DECIMAL(12, 2) AS price_ghs, device, city, referrer, order_id,
                   NULL::VARCHAR AS app_version, 'old' AS platform
            FROM read_parquet({file_list(old)}) WHERE {in_month}""")
    if new:
        sources.append(f"""
            SELECT * FROM (
                SELECT event_id, session_id, nullif(customer_id, 0) AS customer_id, product_id,
                       CASE event_type WHEN 'view' THEN 'page_view'
                                       WHEN 'add_to_cart' THEN 'cart_add'
                                       ELSE event_type END AS event_type,
                       event_ts AT TIME ZONE 'UTC' AS event_ts,
                       (price_pesewas * 0.01::DECIMAL(3, 2))::DECIMAL(12, 2) AS price_ghs,
                       device, city, referrer, order_id, app_version, 'new' AS platform
                FROM read_parquet({file_list(new)})) WHERE {in_month}""")
    db.execute(f"""COPY (
        SELECT event_id, session_id, customer_id, product_id, category, event_type, event_ts,
               price_ghs, device, city, referrer, order_id, app_version, platform
        FROM (SELECT DISTINCT ON (event_id) * FROM ({' UNION ALL '.join(sources)}))
        LEFT JOIN products USING (product_id)
        ORDER BY event_ts, event_id)
        TO '{target}/{month}.parquet' (FORMAT parquet, COMPRESSION zstd)""")


def check_headers(data: Path) -> dict[str, int]:
    """Count the raw rows from file headers, and stop if a source's columns vary."""
    raw_rows = {}
    for pattern, layouts in ((OLD_FILES, 1), (NEW_FILES, 1), ("orders/*/*.parquet", 2)):
        with ThreadPoolExecutor(contract.HEADER_READERS) as readers:
            headers = list(readers.map(contract.parquet_header, data.glob(pattern)))
        found = len({tuple(sorted(columns.items())) for columns, _ in headers})
        require_all([Check(f"column layouts in {pattern}", layouts, found)])
        source = pattern.split("/")[0]
        raw_rows[source] = raw_rows.get(source, 0) + sum(rows for _, rows in headers)
    return raw_rows


def check(db: duckdb.DuckDBPyConnection, data: Path, raw_rows: dict[str, int],
          events: str) -> None:
    """The checks the Spark rebuild makes before it publishes."""
    def one(query: str) -> int:
        return db.execute(query).fetchone()[0]

    for source, rules in ((events, contract.EVENT_RULES), ("order_lines", contract.ORDER_RULES)):
        broken = db.execute("SELECT " + ", ".join(
            f"count_if(NOT coalesce({rule}, false))" for rule in rules.values())
            + f" FROM {source}").fetchone()
        require_all([Check(name, 0, rows) for name, rows in zip(rules, broken)])
    for source, price, batch in ((events, "price_ghs", "event_ts::DATE"),
                                 ("order_lines", "unit_price_ghs", "export_date")):
        odd = one(f"""SELECT count(*) FROM (
            SELECT approx_quantile({price}::DOUBLE / list_price_ghs::DOUBLE, 0.5) AS ratio
            FROM {source} JOIN products USING (product_id) GROUP BY {batch})
            WHERE ratio NOT BETWEEN {contract.LOWEST_PRICE_RATIO}
                                AND {contract.HIGHEST_PRICE_RATIO}""")
        require_all([Check(f"odd {price}", 0, odd)])
    extra_events = one(f"""SELECT coalesce(sum(copies - 1), 0) FROM (
        SELECT count(*) AS copies FROM (
            SELECT event_id FROM '{data}/{OLD_FILES}' UNION ALL
            SELECT event_id FROM '{data}/{NEW_FILES}') GROUP BY hash(event_id))""")
    extra_lines = one("""SELECT coalesce(sum(copies - 1), 0) FROM (
        SELECT count(*) AS copies FROM raw_orders GROUP BY order_id, line_no)""")
    lines = one("SELECT count(*) FROM order_lines")
    require_all([
        Check("events", raw_rows["clickstream"] - extra_events,
              one(f"SELECT count(*) FROM {events}")),
        Check("order lines", raw_rows["orders"] - extra_lines, lines),
        Check("purchases", lines,
              one(f"SELECT count(*) FROM {events} WHERE event_type = 'purchase'")),
        Check("orders far from their purchase event", 0, one(f"""
            SELECT count(*) FROM (SELECT order_id, min(order_ts) AS order_ts
                                  FROM order_lines GROUP BY order_id)
            LEFT JOIN (SELECT order_id, min(event_ts) AS purchase_ts FROM {events}
                       WHERE event_type = 'purchase' GROUP BY order_id) USING (order_id)
            WHERE coalesce(abs(date_diff('second', purchase_ts, order_ts))
                           > {MOST_SECONDS_FROM_PURCHASE}, true)""")),
    ])


def rebuild(db: duckdb.DuckDBPyConnection, arguments: argparse.Namespace) -> None:
    data, target = arguments.data, arguments.out / "events"
    target.mkdir(exist_ok=True)
    started = time.monotonic()

    def done(step: str) -> None:
        print(f"  {step} at {time.monotonic() - started:.0f} s", flush=True)

    raw_rows = check_headers(data)
    clean_orders(db, data)
    done("orders cleaned")
    month = FIRST_MONTH
    for _ in range(MONTHS):
        clean_events(db, data, month, target)
        month = Month(month.end)
    done("events cleaned")
    check(db, data, raw_rows, f"'{target}/*.parquet'")
    db.execute(f"""COPY (FROM order_lines ORDER BY order_ts)
                   TO '{arguments.out}/order_lines.parquet' (FORMAT parquet, COMPRESSION zstd)""")
    done("checks passed, orders written")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("action", choices=["report", "rebuild"])
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory", default="4GB", help="DuckDB's own limit")
    arguments = parser.parse_args()
    started = time.monotonic()
    db = connect(arguments)
    {"report": report, "rebuild": rebuild}[arguments.action](db, arguments)
    seconds = time.monotonic() - started
    peak = next(line for line in Path("/proc/self/status").read_text().splitlines()
                if line.startswith("VmHWM"))
    print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} duckdb {arguments.action}"
          f" {arguments.data.name}, {arguments.threads} threads, limit {arguments.memory}:"
          f" {seconds:.0f} s, peak memory {int(peak.split()[1]) / 1024:,.0f} MiB", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
