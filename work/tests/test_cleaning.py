from datetime import date, datetime
from decimal import Decimal

import pytest

from kloudkart import cleaning, schemas

PLACED = datetime(2025, 1, 10, 18, 30)
OLD_EVENT = {"event_id": "E1", "session_id": "S1", "customer_id": 7, "product_id": 1,
             "event_type": "page_view", "event_ts": PLACED, "price_ghs": 99.99,
             "device": "ios", "city": "Accra", "referrer": "direct", "order_id": None,
             "year": 2025, "month": 1}
NEW_EVENT = {"event_id": "ev1", "session_id": "s-1", "customer_id": 7, "product_id": 1,
             "event_type": "view", "event_ts": datetime(2025, 8, 1, 18, 30),
             "price_pesewas": 9999, "device": "ios", "city": "Accra", "referrer": "direct",
             "order_id": None, "app_version": "5.0.2", "ingest_date": date(2025, 8, 1)}
ORDER = {"order_id": "KK-1", "line_no": 1, "customer_id": "7", "product_id": 1, "quantity": 2,
         "unit_price_ghs": Decimal("50.00"), "discount_ghs": Decimal("20.00"),
         "promo_code": None, "order_ts": PLACED, "channel": "web", "city": "Accra",
         "status": "delivered", "exported_at": datetime(2025, 2, 2, 2, 15),
         "export_date": date(2025, 2, 2)}


@pytest.fixture
def clean_events(spark, products):
    def run(old=(), new=()):
        old_frame = spark.createDataFrame([OLD_EVENT | row for row in old],
                                          schemas.EVENTS_OLD_PLATFORM)
        new_frame = spark.createDataFrame([NEW_EVENT | row for row in new],
                                          schemas.EVENTS_NEW_PLATFORM)
        return cleaning.clean_events(old_frame, new_frame, products).collect()
    return run


@pytest.fixture
def clean_orders(spark, products):
    def run(*rows):
        frame = spark.createDataFrame([ORDER | row for row in rows],
                                      schemas.ORDERS_TEXT_CUSTOMER)
        return cleaning.clean_orders(frame, products).collect()
    return run


@pytest.mark.parametrize(("raw_name", "clean_name"), [
    ("view", "page_view"), ("add_to_cart", "cart_add"), ("wishlist", "wishlist"),
    ("purchase", "purchase"), ("checkout", "checkout")])
def test_new_platform_names_become_the_old_ones_and_unknown_names_survive(
        clean_events, raw_name, clean_name):
    [event] = clean_events(new=[{"event_type": raw_name}])
    assert event.event_type == clean_name


def test_both_platforms_give_the_same_price_in_cedis(clean_events):
    events = clean_events(old=[{}], new=[{}])
    assert [event.price_ghs for event in events] == [Decimal("99.99")] * 2


def test_old_platform_prices_lose_their_floating_point_error(clean_events):
    [event] = clean_events(old=[{"price_ghs": 0.1 + 0.2}])
    assert event.price_ghs == Decimal("0.30")


def test_customer_zero_means_anonymous(clean_events):
    [event] = clean_events(new=[{"customer_id": 0}])
    assert event.customer_id is None


def test_a_resent_event_is_kept_once(clean_events):
    events = clean_events(new=[{}, {"ingest_date": date(2025, 8, 5)}, {"event_id": "ev2"}])
    assert sorted(event.event_id for event in events) == ["ev1", "ev2"]


def test_a_search_is_kept_without_product_or_category(clean_events):
    [event] = clean_events(
        new=[{"event_type": "search", "product_id": None, "price_pesewas": None}])
    assert (event.event_type, event.product_id, event.category) == ("search", None, None)


def test_an_event_takes_its_products_category(clean_events):
    [event] = clean_events(old=[{"product_id": 2}])
    assert event.category == "Groceries"


def test_the_newest_copy_of_an_order_line_wins(clean_orders):
    second_export = {"status": "cancelled", "exported_at": datetime(2025, 3, 5, 2, 15),
                     "export_date": date(2025, 3, 5)}
    [line] = clean_orders(second_export, {"status": "pending"})
    assert line.status == "cancelled"


def test_lines_of_one_order_are_not_mistaken_for_copies(clean_orders):
    assert len(clean_orders({"line_no": 1}, {"line_no": 2})) == 2


@pytest.mark.parametrize(("channel", "recorded", "export", "corrected"), [
    pytest.param("app", datetime(2025, 3, 1, 1, 0), date(2025, 4, 2),
                 datetime(2025, 3, 1, 0, 0), id="first affected minute"),
    pytest.param("app", datetime(2025, 2, 28, 23, 59), date(2025, 3, 2),
                 datetime(2025, 2, 28, 23, 59), id="just before the fault began"),
    pytest.param("app", datetime(2025, 6, 1, 18, 0), date(2025, 9, 2),
                 datetime(2025, 6, 1, 17, 0), id="affected order sent three months late"),
    pytest.param("app", datetime(2026, 5, 1, 0, 30), date(2026, 5, 2),
                 datetime(2026, 4, 30, 23, 30), id="late April order in April's export"),
    pytest.param("app", datetime(2026, 5, 1, 0, 30), date(2026, 6, 2),
                 datetime(2026, 5, 1, 0, 30), id="genuine May order in May's export"),
    pytest.param("web", datetime(2025, 6, 1, 18, 0), date(2025, 7, 2),
                 datetime(2025, 6, 1, 18, 0), id="web is never affected"),
])
def test_only_affected_app_orders_move_back_an_hour(
        clean_orders, channel, recorded, export, corrected):
    [line] = clean_orders({"channel": channel, "order_ts": recorded, "export_date": export})
    assert line.order_ts == corrected
    assert line.recorded_order_ts == recorded


@pytest.mark.parametrize(("raw_id", "number"), [
    ("91123", 91123), ("C0091123", 91123), ("guest", None), ("C12X", None)])
def test_customer_ids_become_numbers(clean_orders, raw_id, number):
    [line] = clean_orders({"customer_id": raw_id})
    assert line.customer_id == number


def test_revenue_is_the_line_value_less_its_discount(clean_orders):
    [line] = clean_orders({})
    assert line.revenue_ghs == Decimal("80.00")


def test_corrections_are_split_and_exact_repeats_dropped(spark):
    lines = spark.createDataFrame([("KK-1", 1)], "order_id STRING, line_no INT")
    fix = ("KK-1", 1, Decimal("5.00"), "not recorded", date(2026, 9, 18))
    unmatched = ("KK-9", 1, Decimal("7.00"), "refund", date(2026, 9, 18))
    corrections = spark.createDataFrame([fix, fix, unmatched], schemas.CORRECTIONS)

    applicable, rejected = cleaning.split_corrections(corrections, lines)

    assert [row.order_id for row in applicable.collect()] == ["KK-1"]
    assert [row.order_id for row in rejected.collect()] == ["KK-9"]


def test_conflicting_corrections_for_one_line_are_both_kept(spark):
    lines = spark.createDataFrame([("KK-1", 1)], "order_id STRING, line_no INT")
    corrections = spark.createDataFrame(
        [("KK-1", 1, Decimal(amount), "not recorded", date(2026, 9, 18))
         for amount in ("5.00", "6.00")], schemas.CORRECTIONS)
    applicable, _ = cleaning.split_corrections(corrections, lines)
    assert applicable.count() == 2
