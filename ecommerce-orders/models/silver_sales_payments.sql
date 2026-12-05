-- grão: uma linha por pagamento
-- chave: payment_id
-- origem: bronze_sales_payments
-- payment_date é o dia de negócio de payment_ts, em UTC

MERGE INTO delta.`__SILVER_SALES_PAYMENTS__` AS target
USING (
    SELECT
        payment_id,
        order_id,
        cast(payment_ts AS date) AS payment_date,
        payment_ts,
        amount_brl,
        status,
        _batch_id,
        _source,
        current_timestamp() AS _loaded_at
    FROM (
        SELECT
            payment_id,
            order_id,
            payment_ts,
            amount_brl,
            status,
            _batch_id,
            _source,
            row_number() OVER (
                PARTITION BY payment_id
                ORDER BY load_date DESC
            ) AS _rn
        FROM delta.`__BRONZE_SALES_PAYMENTS__`
        WHERE load_date <= date '__TO_DATE__'
          AND cast(payment_ts AS date) BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
    ) AS ranked
    WHERE _rn = 1
) AS source
ON target.payment_id = source.payment_id
WHEN MATCHED AND (
    target.order_id <> source.order_id
    OR target.payment_date <> source.payment_date
    OR target.payment_ts <> source.payment_ts
    OR target.amount_brl <> source.amount_brl
    OR target.status <> source.status
) THEN UPDATE SET
    order_id = source.order_id,
    payment_date = source.payment_date,
    payment_ts = source.payment_ts,
    amount_brl = source.amount_brl,
    status = source.status,
    _batch_id = source._batch_id,
    _source = source._source,
    _loaded_at = source._loaded_at
WHEN NOT MATCHED THEN INSERT (
    payment_id,
    order_id,
    payment_date,
    payment_ts,
    amount_brl,
    status,
    _batch_id,
    _source,
    _loaded_at
) VALUES (
    source.payment_id,
    source.order_id,
    source.payment_date,
    source.payment_ts,
    source.amount_brl,
    source.status,
    source._batch_id,
    source._source,
    source._loaded_at
)
