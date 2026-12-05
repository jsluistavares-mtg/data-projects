-- grão: uma linha por pedido
-- chave: order_id
-- origem: bronze_sales_orders
-- order_date é o dia de negócio de order_ts, em UTC

MERGE INTO delta.`__SILVER_SALES_ORDERS__` AS target
USING (
    SELECT
        order_id,
        customer_id,
        cast(order_ts AS date) AS order_date,
        order_ts,
        status,
        _batch_id,
        _source,
        current_timestamp() AS _loaded_at
    FROM (
        SELECT
            order_id,
            customer_id,
            order_ts,
            status,
            _batch_id,
            _source,
            row_number() OVER (
                PARTITION BY order_id
                ORDER BY load_date DESC
            ) AS _rn
        FROM delta.`__BRONZE_SALES_ORDERS__`
        WHERE load_date <= date '__TO_DATE__'
          AND cast(order_ts AS date) BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
    ) AS ranked
    WHERE _rn = 1
) AS source
ON target.order_id = source.order_id
WHEN MATCHED AND (
    target.customer_id <> source.customer_id
    OR target.order_date <> source.order_date
    OR target.order_ts <> source.order_ts
    OR target.status <> source.status
) THEN UPDATE SET
    customer_id = source.customer_id,
    order_date = source.order_date,
    order_ts = source.order_ts,
    status = source.status,
    _batch_id = source._batch_id,
    _source = source._source,
    _loaded_at = source._loaded_at
WHEN NOT MATCHED THEN INSERT (
    order_id,
    customer_id,
    order_date,
    order_ts,
    status,
    _batch_id,
    _source,
    _loaded_at
) VALUES (
    source.order_id,
    source.customer_id,
    source.order_date,
    source.order_ts,
    source.status,
    source._batch_id,
    source._source,
    source._loaded_at
)
