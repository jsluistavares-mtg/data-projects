-- grão: uma linha por reembolso
-- chave: refund_id
-- origem: bronze_sales_refunds
-- refund_date é o dia de negócio de refund_ts, em UTC

MERGE INTO delta.`__SILVER_SALES_REFUNDS__` AS target
USING (
    SELECT
        refund_id,
        order_id,
        cast(refund_ts AS date) AS refund_date,
        refund_ts,
        amount_brl,
        _batch_id,
        _source,
        current_timestamp() AS _loaded_at
    FROM (
        SELECT
            refund_id,
            order_id,
            refund_ts,
            amount_brl,
            _batch_id,
            _source,
            row_number() OVER (
                PARTITION BY refund_id
                ORDER BY load_date DESC
            ) AS _rn
        FROM delta.`__BRONZE_SALES_REFUNDS__`
        WHERE load_date <= date '__TO_DATE__'
          AND cast(refund_ts AS date) BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
    ) AS ranked
    WHERE _rn = 1
) AS source
ON target.refund_id = source.refund_id
WHEN MATCHED AND (
    target.order_id <> source.order_id
    OR target.refund_date <> source.refund_date
    OR target.refund_ts <> source.refund_ts
    OR target.amount_brl <> source.amount_brl
) THEN UPDATE SET
    order_id = source.order_id,
    refund_date = source.refund_date,
    refund_ts = source.refund_ts,
    amount_brl = source.amount_brl,
    _batch_id = source._batch_id,
    _source = source._source,
    _loaded_at = source._loaded_at
WHEN NOT MATCHED THEN INSERT (
    refund_id,
    order_id,
    refund_date,
    refund_ts,
    amount_brl,
    _batch_id,
    _source,
    _loaded_at
) VALUES (
    source.refund_id,
    source.order_id,
    source.refund_date,
    source.refund_ts,
    source.amount_brl,
    source._batch_id,
    source._source,
    source._loaded_at
)
