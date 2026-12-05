"""Carga da gold: dimensões inteiras e fatos no intervalo efetivo."""

from delta.tables import DeltaTable

from src.config import GOLD_DIMS, Run
from src.quality import assert_frame_key
from src.sql import read_model

_FACT_KEYS = {
    "gold_sales_fct_order_items": "order_item_id",
    "gold_sales_fct_orders": "order_id",
    "gold_sales_fct_daily_revenue": "order_date",
}

_DIM_KEYS = {
    "gold_sales_dim_customer": "customer_id",
    "gold_sales_dim_product": "product_id",
}


def _write_overwrite(frame, path: str) -> None:
    frame.write.format("delta").mode("overwrite").save(path)


def _write_range(spark, frame, path: str, run: Run) -> None:
    predicate = (
        f"order_date >= '{run.effective_from}' AND order_date <= '{run.date_to}'"
    )
    writer = frame.write.format("delta").mode("overwrite")
    if DeltaTable.isDeltaTable(spark, path):
        writer = writer.option("replaceWhere", predicate)
    else:
        writer = writer.partitionBy("order_date")
    writer.save(path)


def load_gold(spark, run: Run) -> None:
    print(
        "gold publicada em order_date "
        f"{run.effective_from}..{run.date_to} "
        f"(comando {run.date_from}..{run.date_to}, atraso {run.late_days} dias)"
    )
    replacements = run.replacements()
    frames: dict = {}
    daily = None
    try:
        for table, column in {**_DIM_KEYS, **_FACT_KEYS}.items():
            if table == "gold_sales_fct_daily_revenue":
                continue
            frame = read_model(spark, f"{table}.sql", replacements).coalesce(1).cache()
            frames[table] = frame
            assert_frame_key(frame, column, table, run)
        for table in GOLD_DIMS:
            _write_overwrite(frames[table], run.table_path("gold", table))
            print(f"gold {table}: {frames[table].count()} linhas")
        for table in ("gold_sales_fct_order_items", "gold_sales_fct_orders"):
            _write_range(spark, frames[table], run.table_path("gold", table), run)
            print(f"gold {table}: {frames[table].count()} linhas no intervalo")
        daily = (
            read_model(spark, "gold_sales_fct_daily_revenue.sql", replacements)
            .coalesce(1)
            .cache()
        )
        assert_frame_key(daily, "order_date", "gold_sales_fct_daily_revenue", run)
        _write_range(
            spark, daily, run.table_path("gold", "gold_sales_fct_daily_revenue"), run
        )
        print(f"gold gold_sales_fct_daily_revenue: {daily.count()} linhas no intervalo")
        consumption = read_model(spark, "consumption_daily_net_revenue.sql", replacements)
        for row in consumption.collect():
            print(
                f"consumo order_date={row.order_date} pedidos={row.order_count} "
                f"net_amount_brl={row.net_amount_brl}"
            )
    finally:
        for frame in frames.values():
            frame.unpersist()
        if daily is not None:
            daily.unpersist()
