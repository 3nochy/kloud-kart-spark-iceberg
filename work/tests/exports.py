"""Build small raw exports on disk, with the same file layouts as the real ones."""

from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

EVENT_COMMON = {
    "event_id": pa.string(), "session_id": pa.string(), "customer_id": pa.int64(),
    "product_id": pa.int32(), "event_type": pa.string(), "device": pa.string(),
    "city": pa.string(), "referrer": pa.string(), "order_id": pa.string()}
OLD_EVENT_COLUMNS = EVENT_COMMON | {"event_ts": pa.timestamp("us"), "price_ghs": pa.float64()}
NEW_EVENT_COLUMNS = EVENT_COMMON | {
    "event_ts": pa.timestamp("us", tz="UTC"), "price_pesewas": pa.int64(),
    "app_version": pa.string()}
ORDER_FILE_COLUMNS = {
    "order_id": pa.string(), "line_no": pa.int32(), "customer_id": pa.string(),
    "product_id": pa.int32(), "quantity": pa.int32(), "unit_price_ghs": pa.decimal128(12, 2),
    "discount_ghs": pa.decimal128(12, 2), "promo_code": pa.string(),
    "order_ts": pa.timestamp("us"), "channel": pa.string(), "city": pa.string(),
    "status": pa.string(), "exported_at": pa.timestamp("us")}
PRODUCT_COLUMNS = {
    "product_id": pa.int32(), "product_name": pa.string(), "category": pa.string(),
    "subcategory": pa.string(), "brand": pa.string(), "list_price_ghs": pa.decimal128(12, 2),
    "launched_on": pa.date32()}
PROMOTION_HEADER = ("promo_code,promo_name,category,hero_product_id,discount_pct,"
                    "starts_at_local,ends_at_local\n")
CORRECTION_HEADER = "order_id,line_no,correct_discount_ghs,reason,raised_on\n"
PRODUCT = {"product_id": 1, "product_name": "Shirt", "category": "Fashion",
           "subcategory": "Shirts", "brand": "Osu Street", "list_price_ghs": Decimal("100.00"),
           "launched_on": date(2024, 1, 1)}


def write_parquet(path, columns, rows=()):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(list(rows), schema=pa.schema(columns)), path)


def write_reference(root, corrections=()):
    write_parquet(root / "reference/products.parquet", PRODUCT_COLUMNS, [PRODUCT])
    (root / "reference/promotions.csv").write_text(
        PROMOTION_HEADER + "FS1,Flash,Fashion,1,20,2025-01-10 18:00,2025-01-10 20:00\n")
    (root / "corrections").mkdir(exist_ok=True)
    (root / "corrections/finance_corrections.csv").write_text(
        CORRECTION_HEADER + "".join(f"{row}\n" for row in corrections))


def purchase(order_id, placed_at, *, platform):
    """One view and one purchase event, as either platform would send them."""
    shared = {"session_id": f"S-{order_id}", "customer_id": 7, "product_id": 1,
              "device": "ios", "city": "Accra", "referrer": "direct", "event_ts": placed_at}
    view_name = "page_view" if platform == "old" else "view"
    price = {"price_ghs": 100.0} if platform == "old" else {"price_pesewas": 10000}
    return [shared | price | {"event_id": f"{order_id}-view", "event_type": view_name},
            shared | price | {"event_id": f"{order_id}-buy", "event_type": "purchase",
                              "order_id": order_id}]


def order_line(order_id, recorded_at, exported_at, **changes):
    return {"order_id": order_id, "line_no": 1, "customer_id": "C0000007", "product_id": 1,
            "quantity": 1, "unit_price_ghs": Decimal("100.00"), "discount_ghs": Decimal("0.00"),
            "promo_code": None, "order_ts": recorded_at, "channel": "web", "city": "Accra",
            "status": "delivered", "exported_at": exported_at} | changes


def write_small_export(root):
    """Three orders across both platforms, containing each problem the real data has."""
    january = datetime(2025, 1, 10, 18, 30)
    march = datetime(2026, 3, 17, 18, 30)
    june = datetime(2026, 6, 5, 9, 0)
    write_reference(root, corrections=[
        "KK-2,1,25.00,not recorded,2026-09-18", "KK-2,1,25.00,not recorded,2026-09-18",
        "KK-99,1,10.00,complaint,2026-09-18"])
    write_parquet(root / "clickstream/year=2025/month=01/part-0.parquet", OLD_EVENT_COLUMNS,
                  purchase("KK-1", january, platform="old"))
    write_parquet(root / "clickstream/ingest_date=2026-03-17/part-0.parquet", NEW_EVENT_COLUMNS,
                  purchase("KK-2", march, platform="new"))
    write_parquet(root / "clickstream/ingest_date=2026-03-20/part-0.parquet", NEW_EVENT_COLUMNS,
                  purchase("KK-2", march, platform="new"))
    write_parquet(root / "clickstream/ingest_date=2026-06-05/part-0.parquet", NEW_EVENT_COLUMNS,
                  purchase("KK-3", june, platform="new"))
    january_export = datetime(2025, 2, 2, 2, 15)
    write_parquet(root / "orders/export_date=2025-02-02/part-0.parquet",
                  ORDER_FILE_COLUMNS | {"customer_id": pa.int64()},
                  [order_line("KK-1", january, january_export, customer_id=7)])
    late_app_clock = datetime(2026, 3, 17, 19, 30)
    write_parquet(root / "orders/export_date=2026-04-02/part-0.parquet", ORDER_FILE_COLUMNS,
                  [order_line("KK-2", late_app_clock, datetime(2026, 4, 2, 2, 15),
                              channel="app")])
    write_june_orders(root, "export_date=2026-07-02", datetime(2026, 7, 2, 2, 15), "pending")
    write_june_orders(root, "export_date=2026-07-05", datetime(2026, 7, 5, 2, 15), "returned")


def write_june_orders(root, folder, exported_at, status, order_id="KK-3",
                      order_ts=datetime(2026, 6, 5, 9, 0)):
    write_parquet(root / "orders" / folder / "part-0.parquet", ORDER_FILE_COLUMNS,
                  [order_line(order_id, order_ts, exported_at, status=status)])
