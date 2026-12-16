"""Explicit column layouts of every raw export, as Spark DDL strings.

The trailing columns of the Parquet layouts are folder names, not file columns.
"""

EVENTS_OLD_PLATFORM = """
    event_id STRING, session_id STRING, customer_id BIGINT, product_id INT,
    event_type STRING, event_ts TIMESTAMP_NTZ, price_ghs DOUBLE, device STRING,
    city STRING, referrer STRING, order_id STRING,
    year INT, month INT
"""

EVENTS_NEW_PLATFORM = """
    event_id STRING, session_id STRING, customer_id BIGINT, product_id INT,
    event_type STRING, event_ts TIMESTAMP, price_pesewas BIGINT, device STRING,
    city STRING, referrer STRING, order_id STRING, app_version STRING,
    ingest_date DATE
"""

ORDERS_TEMPLATE = """
    order_id STRING, line_no INT, customer_id {customer_id_type}, product_id INT,
    quantity INT, unit_price_ghs DECIMAL(12, 2), discount_ghs DECIMAL(12, 2),
    promo_code STRING, order_ts TIMESTAMP_NTZ, channel STRING, city STRING,
    status STRING, exported_at TIMESTAMP_NTZ,
    export_date DATE
"""
ORDERS_NUMERIC_CUSTOMER = ORDERS_TEMPLATE.format(customer_id_type="BIGINT")
ORDERS_TEXT_CUSTOMER = ORDERS_TEMPLATE.format(customer_id_type="STRING")

PRODUCTS = """
    product_id INT, product_name STRING, category STRING, subcategory STRING,
    brand STRING, list_price_ghs DECIMAL(12, 2), launched_on DATE
"""

PROMOTIONS = """
    promo_code STRING, promo_name STRING, category STRING, hero_product_id INT,
    discount_pct INT, starts_at_local TIMESTAMP_NTZ, ends_at_local TIMESTAMP_NTZ
"""

CORRECTIONS = """
    order_id STRING, line_no INT, correct_discount_ghs DECIMAL(12, 2),
    reason STRING, raised_on DATE
"""
