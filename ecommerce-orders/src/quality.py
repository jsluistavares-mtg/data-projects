"""Contrato de chave. Falha aqui impede a escrita da gold."""

from pyspark.sql.functions import col, count, countDistinct, sum as spark_sum

from src.config import Run


class QualityError(RuntimeError):
    pass


_KEYS = (
    ("silver_sales_customers", "customer_id"),
    ("silver_sales_products", "product_id"),
    ("silver_sales_orders", "order_id"),
    ("silver_sales_order_items", "order_item_id"),
    ("silver_sales_payments", "payment_id"),
    ("silver_sales_refunds", "refund_id"),
)

_FOREIGN_KEYS = (
    ("silver_sales_orders", "customer_id", "silver_sales_customers", "customer_id"),
    ("silver_sales_order_items", "order_id", "silver_sales_orders", "order_id"),
    ("silver_sales_order_items", "product_id", "silver_sales_products", "product_id"),
    ("silver_sales_payments", "order_id", "silver_sales_orders", "order_id"),
    ("silver_sales_refunds", "order_id", "silver_sales_orders", "order_id"),
)


def _interval(run: Run) -> str:
    return (
        f"intervalo {run.effective_from}..{run.date_to} nao foi publicado na gold"
    )


def _key_failure(spark, path: str, column: str) -> str | None:
    if not column.isidentifier():
        raise ValueError(column)
    row = spark.sql(
        f"""
        SELECT
            count(*) AS row_count,
            count(distinct {column}) AS distinct_count,
            coalesce(sum(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END), 0) AS null_count
        FROM delta.`{path}`
        """
    ).collect()[0]
    if row.null_count or row.row_count != row.distinct_count:
        return (
            f"{column} duplicada ou nula "
            f"(linhas={row.row_count}, distintos={row.distinct_count}, nulos={row.null_count})"
        )
    return None


def assert_silver_quality(spark, run: Run) -> None:
    failures: list[str] = []
    for table, column in _KEYS:
        failure = _key_failure(spark, run.table_path("silver", table), column)
        if failure:
            failures.append(f"{table}.{failure}")
    for child, child_column, parent, parent_column in _FOREIGN_KEYS:
        orphans = spark.sql(
            f"""
            SELECT count(*) AS orphans
            FROM delta.`{run.table_path("silver", child)}` AS child
            LEFT ANTI JOIN delta.`{run.table_path("silver", parent)}` AS parent
              ON child.{child_column} = parent.{parent_column}
            """
        ).collect()[0].orphans
        if orphans:
            failures.append(
                f"{child}.{child_column} sem {parent}.{parent_column} ({orphans} linhas)"
            )
    in_range = spark.sql(
        f"""
        SELECT coalesce(sum(
            CASE
                WHEN order_date BETWEEN date '{run.date_from}' AND date '{run.date_to}'
                THEN 1 ELSE 0
            END
        ), 0) AS in_range
        FROM delta.`{run.table_path("silver", "silver_sales_orders")}`
        """
    ).collect()[0].in_range
    if in_range == 0:
        failures.append(
            f"silver_sales_orders sem pedido em {run.date_from}..{run.date_to}"
        )
    if failures:
        detail = "; ".join(failures)
        raise QualityError(
            f"qualidade falhou na silver; {_interval(run)}; {detail}"
        )
    print(
        f"qualidade ok na silver; pedidos no intervalo {run.date_from}..{run.date_to}: {in_range}"
    )


def assert_frame_key(frame, column: str, table: str, run: Run) -> None:
    row = frame.agg(
        count("*").alias("row_count"),
        countDistinct(col(column)).alias("distinct_count"),
        spark_sum(col(column).isNull().cast("int")).alias("null_count"),
    ).collect()[0]
    nulls = row.null_count or 0
    if nulls or row.row_count != row.distinct_count:
        raise QualityError(
            "qualidade falhou na gold; "
            f"{_interval(run)}; "
            f"{table}.{column} duplicada ou nula "
            f"(linhas={row.row_count}, distintos={row.distinct_count}, nulos={nulls})"
        )
