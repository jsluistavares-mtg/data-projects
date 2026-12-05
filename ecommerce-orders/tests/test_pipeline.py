import csv
import json
from decimal import Decimal

import pytest

from src.config import PROJECT_ROOT, parse_date
from src.load import publish_gold, run_load
from src.quality import QualityError

SAMPLES = PROJECT_ROOT / "data" / "samples"
BATCH_1 = SAMPLES / "batch_2026-01-07"
BATCH_2 = SAMPLES / "batch_2026-01-08"
MANIFEST = json.loads((SAMPLES / "manifest.json").read_text(encoding="utf-8"))

ORDER_COLUMNS = [
    "order_id",
    "customer_id",
    "order_date",
    "status",
    "amount_brl",
    "paid_amount_brl",
    "refund_amount_brl",
    "net_amount_brl",
    "_batch_id",
    "_source",
]


def _load_batch(spark, lake, batch_dir, date_from, date_to):
    run_load(
        spark,
        lake=str(lake),
        batch_dir=str(batch_dir),
        date_from=date_from,
        date_to=date_to,
        late_days=3,
    )


def _orders(spark, lake):
    return spark.read.format("delta").load((lake / "gold" / "gold_sales_fct_orders").as_posix())


def _rows(frame, columns):
    return sorted(tuple(row[column] for column in columns) for row in frame.select(*columns).collect())


def _order_amounts(spark, lake, order_id):
    row = (
        _orders(spark, lake)
        .where(f"order_id = '{order_id}'")
        .select("amount_brl", "paid_amount_brl", "refund_amount_brl", "net_amount_brl")
        .collect()
    )
    assert len(row) == 1
    return row[0]


def _day_net(spark, lake, order_date):
    rows = (
        _orders(spark, lake)
        .where(f"order_date = date '{order_date}'")
        .select("net_amount_brl")
        .collect()
    )
    return (len(rows), sum((row.net_amount_brl for row in rows), Decimal("0.00")))


def _refund_amount() -> Decimal:
    path = BATCH_2 / "refunds.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 1
    return Decimal(rows[0]["amount_brl"])


def test_parse_date_rejects_invalid_value():
    with pytest.raises(ValueError):
        parse_date("07/01/2026", "--from")


def test_keys_are_unique_and_net_matches_paid_minus_refund(spark, tmp_path):
    lake = tmp_path / "lake"
    _load_batch(spark, lake, BATCH_1, "2026-01-01", "2026-01-07")
    _load_batch(spark, lake, BATCH_2, "2026-01-08", "2026-01-08")
    keys = {
        "silver/silver_sales_customers": "customer_id",
        "silver/silver_sales_products": "product_id",
        "silver/silver_sales_orders": "order_id",
        "silver/silver_sales_order_items": "order_item_id",
        "silver/silver_sales_payments": "payment_id",
        "silver/silver_sales_refunds": "refund_id",
        "gold/gold_sales_dim_customer": "customer_id",
        "gold/gold_sales_dim_product": "product_id",
        "gold/gold_sales_fct_order_items": "order_item_id",
        "gold/gold_sales_fct_orders": "order_id",
        "gold/gold_sales_fct_daily_revenue": "order_date",
    }
    for relative, column in keys.items():
        frame = spark.read.format("delta").load((lake / relative).as_posix())
        total = frame.count()
        distinct = frame.select(column).distinct().count()
        nulls = frame.where(frame[column].isNull()).count()
        assert total > 0
        assert nulls == 0
        assert total == distinct

    orders = _orders(spark, lake)
    mismatch = orders.where("net_amount_brl <> paid_amount_brl - refund_amount_brl").count()
    assert mismatch == 0

    from pyspark.sql.functions import sum as spark_sum

    daily = spark.read.format("delta").load(
        (lake / "gold" / "gold_sales_fct_daily_revenue").as_posix()
    )
    order_net = orders.groupBy("order_date").agg(spark_sum("net_amount_brl").alias("fact_net"))
    mismatch_daily = daily.join(order_net, "order_date").where("net_amount_brl <> fact_net")
    assert mismatch_daily.count() == 0


def test_rerun_same_interval_is_idempotent(spark, tmp_path):
    lake = tmp_path / "lake"
    _load_batch(spark, lake, BATCH_1, "2026-01-01", "2026-01-07")
    first = _rows(_orders(spark, lake), ORDER_COLUMNS)
    _load_batch(spark, lake, BATCH_1, "2026-01-01", "2026-01-07")
    second = _rows(_orders(spark, lake), ORDER_COLUMNS)
    assert first == second
    assert len(first) == MANIFEST["batch_1"]["orders"]


def test_late_batch_updates_net_without_duplicate_orders(spark, tmp_path):
    lake = tmp_path / "lake"
    _load_batch(spark, lake, BATCH_1, "2026-01-01", "2026-01-07")
    late_id = MANIFEST["sample_late_order_id"]
    refund_id = MANIFEST["refund_order_id"]
    before_late = _order_amounts(spark, lake, late_id)
    before_refund = _order_amounts(spark, lake, refund_id)
    january_first = _day_net(spark, lake, "2026-01-01")
    orders_before = _orders(spark, lake).count()

    _load_batch(spark, lake, BATCH_2, "2026-01-08", "2026-01-08")

    after_late = _order_amounts(spark, lake, late_id)
    after_refund = _order_amounts(spark, lake, refund_id)
    assert before_late.paid_amount_brl == Decimal("0.00")
    assert after_late.paid_amount_brl == after_late.amount_brl
    assert after_late.net_amount_brl == after_late.amount_brl
    assert after_late.net_amount_brl > before_late.net_amount_brl
    assert after_refund.net_amount_brl == before_refund.net_amount_brl - _refund_amount()
    assert _day_net(spark, lake, "2026-01-01") == january_first
    assert _orders(spark, lake).count() == orders_before + MANIFEST["batch_2"]["orders"]
    assert _orders(spark, lake).select("order_id").distinct().count() == _orders(spark, lake).count()

    city = (
        spark.read.format("delta")
        .load((lake / "gold" / "gold_sales_dim_customer").as_posix())
        .where("customer_id = 'cus_0000'")
        .select("city")
        .collect()[0]
        .city
    )
    assert city == MANIFEST["customer_city_change"]["city_batch_2"]


def test_duplicate_silver_key_blocks_gold(spark, tmp_path):
    lake = tmp_path / "lake"
    _load_batch(spark, lake, BATCH_1, "2026-01-01", "2026-01-07")
    before = _rows(_orders(spark, lake), ORDER_COLUMNS)
    silver = (lake / "silver" / "silver_sales_orders").as_posix()
    duplicate = spark.read.format("delta").load(silver).limit(1)
    duplicate.write.format("delta").mode("append").save(silver)

    from src.config import make_run

    run = make_run(
        lake=str(lake),
        batch_dir=str(BATCH_1),
        date_from="2026-01-01",
        date_to="2026-01-07",
        late_days=3,
    )
    with pytest.raises(QualityError, match="nao foi publicado na gold"):
        publish_gold(spark, run)
    assert _rows(_orders(spark, lake), ORDER_COLUMNS) == before
