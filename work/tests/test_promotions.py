from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from exports import write_small_export

import build_promotions
import rebuild_history
from kloudkart import promotions, schemas
from kloudkart.contract import ContractError
from kloudkart.tables import PROMOTION_PERFORMANCE, Lake

SALE_START = datetime(2026, 2, 19, 10, 0)
SALE = {"promo_code": "FS1", "promo_name": "Flash", "category": "Fashion", "hero_product_id": 1,
        "discount_pct": 20, "starts_at_local": SALE_START,
        "ends_at_local": SALE_START + timedelta(hours=2)}
EVENT_SCHEMA = "event_type STRING, event_ts TIMESTAMP_NTZ, category STRING"
LINE_SCHEMA = """order_id STRING, order_ts TIMESTAMP_NTZ, category STRING, status STRING,
    customer_id BIGINT, promo_code STRING, revenue_ghs DECIMAL(14, 2),
    discount_ghs DECIMAL(12, 2)"""


def sale(code, start, hours=2, category="Fashion"):
    return SALE | {"promo_code": code, "starts_at_local": start, "category": category,
                   "ends_at_local": start + timedelta(hours=hours)}


def line(order_id, placed_at, revenue, **changes):
    return {"order_id": order_id, "order_ts": placed_at, "category": "Fashion",
            "status": "delivered", "customer_id": 7, "promo_code": None,
            "revenue_ghs": Decimal(revenue), "discount_ghs": Decimal("0.00")} | changes


@pytest.fixture
def calendar(spark):
    return lambda *sales: spark.createDataFrame(list(sales), schemas.PROMOTIONS)


@pytest.fixture
def ordinary_days(calendar):
    def run(*sales, weeks=promotions.COMPARISON_WEEKS):
        windows = promotions.ordinary_windows(calendar(*sales), weeks).collect()
        return sorted(row.window_start.date() for row in windows if row.promo_code == "FS1")
    return run


@pytest.fixture
def performance(spark, calendar):
    """The promotion table's row for FS1, from the given sales, order lines and events."""
    def run(*sales, lines=(), events=()):
        promos = calendar(*sales)
        windows = promotions.promotion_windows(promos).unionByName(
            promotions.ordinary_windows(promos))
        measured = promotions.measure_windows(
            spark.createDataFrame(list(events), EVENT_SCHEMA),
            spark.createDataFrame(list(lines), LINE_SCHEMA), windows)
        table = promotions.compare_with_ordinary_days(measured, promos)
        return table.filter("promo_code = 'FS1'").first()
    return run


def test_ordinary_days_are_the_same_weekday_four_weeks_either_side(ordinary_days):
    assert ordinary_days(SALE) == [
        date(2026, 1, 22), date(2026, 1, 29), date(2026, 2, 5), date(2026, 2, 12),
        date(2026, 2, 26), date(2026, 3, 5), date(2026, 3, 12), date(2026, 3, 19)]


def test_the_number_of_weeks_can_be_changed(ordinary_days):
    assert ordinary_days(SALE, weeks=1) == [date(2026, 2, 12), date(2026, 2, 26)]


@pytest.mark.parametrize(("other_start", "is_left_out"), [
    pytest.param(datetime(2026, 2, 12, 11, 0), True, id="overlaps the hours"),
    pytest.param(datetime(2026, 2, 12, 12, 0), False, id="starts as the window ends"),
    pytest.param(datetime(2026, 2, 12, 18, 0), False, id="later the same day"),
])
def test_a_day_with_another_sale_in_those_hours_is_left_out(
        ordinary_days, other_start, is_left_out):
    days = ordinary_days(SALE, sale("FS2", other_start, category="Groceries"), weeks=1)
    assert (date(2026, 2, 12) not in days) == is_left_out


def test_the_almost_empty_days_are_left_out(ordinary_days):
    assert ordinary_days(sale("FS1", datetime(2025, 7, 5, 20, 0)), weeks=1) == [
        date(2025, 6, 28)]


def test_days_outside_the_history_are_left_out(ordinary_days):
    assert ordinary_days(sale("FS1", datetime(2024, 10, 3, 18, 0)), weeks=1) == [
        date(2024, 10, 10)]


def test_lift_is_the_sale_less_the_middle_ordinary_day(performance):
    ordinary = [line(f"o{week}", SALE_START + timedelta(weeks=week), revenue)
                for week, revenue in zip((-4, -3, -2, -1, 1, 2, 3, 4),
                                         (10, 10, 11, 12, 12, 13, 13, 9000))]
    result = performance(SALE, lines=[line("a", SALE_START, 30), *ordinary])
    assert (result.revenue_ghs, result.ordinary_revenue_ghs) == (Decimal(30), Decimal(12))
    assert (result.revenue_ghs_lift, result.revenue_ghs_lift_pct) == (Decimal(18), Decimal(150))


def test_ordinary_days_without_orders_count_as_zero(performance):
    result = performance(SALE, lines=[
        line("a", SALE_START, 30), line("b", SALE_START + timedelta(weeks=1), 10)])
    assert result.ordinary_revenue_ghs == Decimal(0)
    assert result.revenue_ghs_lift_pct is None


def test_the_window_includes_its_start_and_excludes_its_end(performance):
    result = performance(SALE, lines=[
        line("a", SALE_START, 1), line("b", SALE_START + timedelta(hours=1, minutes=59), 2),
        line("c", SALE_START + timedelta(hours=2), 4),
        line("d", SALE_START - timedelta(seconds=1), 8)])
    assert (result.orders, result.revenue_ghs) == (2, Decimal(3))


def test_only_the_promoted_category_counts(performance):
    lines = [line("a", SALE_START, 1), line("b", SALE_START, 2, category="Groceries")]
    assert performance(SALE, lines=lines).orders == 1
    assert performance(SALE | {"category": "ALL"}, lines=lines).orders == 2


def test_orders_are_counted_once_and_cancelled_ones_not_at_all(performance):
    result = performance(SALE, lines=[
        line("a", SALE_START, 1), line("a", SALE_START, 2),
        line("b", SALE_START, 4, status="cancelled")])
    assert (result.orders, result.revenue_ghs) == (1, Decimal(3))


def test_the_wholesale_customer_is_separated_and_pending_revenue_shown(performance):
    result = performance(SALE, lines=[
        line("a", SALE_START, 5, status="pending"),
        line("b", SALE_START, 900, customer_id=promotions.WHOLESALE_CUSTOMER)])
    assert (result.orders, result.retail_orders) == (2, 1)
    assert (result.revenue_ghs, result.retail_revenue_ghs) == (Decimal(905), Decimal(5))
    assert result.pending_revenue_ghs == Decimal(5)


def every_ordinary_week(revenue, discount="0.00"):
    return [line(f"o{week}", SALE_START + timedelta(weeks=week), revenue,
                 discount_ghs=Decimal(discount)) for week in (-4, -3, -2, -1, 1, 2, 3, 4)]


def test_break_even_margin_is_the_extra_discount_over_the_extra_sales(performance):
    # 100 of sales at list price, 20 of it given away; ordinary days sell 10.
    result = performance(SALE, lines=[
        line("a", SALE_START, 80, discount_ghs=Decimal(20)), *every_ordinary_week(10)])
    assert (result.retail_discount_ghs_lift, result.retail_revenue_ghs_lift) == (
        Decimal(20), Decimal(70))
    assert result.break_even_margin_pct == Decimal("22.2")


def test_a_sale_that_sold_less_than_ordinary_days_pays_at_no_margin(performance):
    result = performance(SALE, lines=[
        line("a", SALE_START, 4, discount_ghs=Decimal(1)), *every_ordinary_week(10)])
    assert result.break_even_margin_pct is None


def test_wholesale_discounts_are_left_out_of_the_break_even_margin(performance):
    result = performance(SALE, lines=[
        line("a", SALE_START, 80, discount_ghs=Decimal(20)),
        line("b", SALE_START, 900, discount_ghs=Decimal(100),
             customer_id=promotions.WHOLESALE_CUSTOMER), *every_ordinary_week(10)])
    assert result.break_even_margin_pct == Decimal("22.2")


def test_each_kind_of_event_is_counted(performance):
    names = ["page_view"] * 3 + ["cart_add"] * 2 + ["purchase", "wishlist"]
    result = performance(SALE, events=[(name, SALE_START, "Fashion") for name in names])
    assert (result.views, result.cart_adds, result.purchases) == (3, 2, 1)


def test_the_job_publishes_one_row_per_promotion(spark, tmp_path):
    write_small_export(tmp_path)
    rebuild_history.run(spark, tmp_path, "promotion_job")
    build_promotions.run(spark, "promotion_job")
    [row] = Lake(spark, "promotion_job").read(PROMOTION_PERFORMANCE).collect()
    assert (row.promo_code, row.orders, row.revenue_ghs) == ("FS1", 1, Decimal("100.00"))


def test_building_before_any_rebuild_is_refused(spark):
    with pytest.raises(ContractError, match="run rebuild_history.py first"):
        build_promotions.run(spark, "nothing_here")
