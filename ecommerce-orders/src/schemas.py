"""Contrato físico dos arquivos de origem e das tabelas Delta."""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MONEY = DecimalType(18, 2)

CUSTOMERS = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("customer_name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("signup_date", DateType(), False),
    ]
)

PRODUCTS = StructType(
    [
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), False),
        StructField("category", StringType(), False),
        StructField("unit_price_brl", MONEY, False),
    ]
)

ORDERS = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("order_ts", TimestampType(), False),
        StructField("status", StringType(), False),
    ]
)

ORDER_ITEMS = StructType(
    [
        StructField("order_item_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("unit_price_brl", MONEY, False),
    ]
)

PAYMENTS = StructType(
    [
        StructField("payment_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("payment_ts", TimestampType(), False),
        StructField("amount_brl", MONEY, False),
        StructField("status", StringType(), False),
    ]
)

REFUNDS = StructType(
    [
        StructField("refund_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("refund_ts", TimestampType(), False),
        StructField("amount_brl", MONEY, False),
    ]
)

SOURCE_FILES: dict[str, tuple[str, StructType]] = {
    "bronze_sales_customers": ("customers.csv", CUSTOMERS),
    "bronze_sales_products": ("products.csv", PRODUCTS),
    "bronze_sales_orders": ("orders.csv", ORDERS),
    "bronze_sales_order_items": ("order_items.csv", ORDER_ITEMS),
    "bronze_sales_payments": ("payments.csv", PAYMENTS),
    "bronze_sales_refunds": ("refunds.csv", REFUNDS),
}

_AUDIT = [
    ("_batch_id", StringType()),
    ("_source", StringType()),
    ("_loaded_at", TimestampType()),
]


def _with_audit(fields: list[StructField]) -> StructType:
    audited = list(fields)
    audited.extend(StructField(name, data_type, True) for name, data_type in _AUDIT)
    return StructType(audited)


SILVER_SCHEMAS: dict[str, StructType] = {
    "silver_sales_customers": _with_audit(list(CUSTOMERS.fields)),
    "silver_sales_products": _with_audit(list(PRODUCTS.fields)),
    "silver_sales_orders": _with_audit(
        [
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_date", DateType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("status", StringType(), True),
        ]
    ),
    "silver_sales_order_items": _with_audit(
        [
            StructField("order_item_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price_brl", MONEY, True),
            StructField("amount_brl", MONEY, True),
        ]
    ),
    "silver_sales_payments": _with_audit(
        [
            StructField("payment_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("payment_date", DateType(), True),
            StructField("payment_ts", TimestampType(), True),
            StructField("amount_brl", MONEY, True),
            StructField("status", StringType(), True),
        ]
    ),
    "silver_sales_refunds": _with_audit(
        [
            StructField("refund_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("refund_date", DateType(), True),
            StructField("refund_ts", TimestampType(), True),
            StructField("amount_brl", MONEY, True),
        ]
    ),
}
