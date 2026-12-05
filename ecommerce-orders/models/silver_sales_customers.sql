-- grão: uma linha por cliente
-- chave: customer_id
-- origem: bronze_sales_customers
-- SCD1: o lote com maior load_date até a data final do comando vence

MERGE INTO delta.`__SILVER_SALES_CUSTOMERS__` AS target
USING (
    SELECT
        customer_id,
        customer_name,
        city,
        signup_date,
        _batch_id,
        _source,
        current_timestamp() AS _loaded_at
    FROM (
        SELECT
            customer_id,
            customer_name,
            city,
            signup_date,
            _batch_id,
            _source,
            row_number() OVER (
                PARTITION BY customer_id
                ORDER BY load_date DESC
            ) AS _rn
        FROM delta.`__BRONZE_SALES_CUSTOMERS__`
        WHERE load_date <= date '__TO_DATE__'
    ) AS ranked
    WHERE _rn = 1
) AS source
ON target.customer_id = source.customer_id
WHEN MATCHED AND (
    target.customer_name <> source.customer_name
    OR target.city <> source.city
    OR target.signup_date <> source.signup_date
) THEN UPDATE SET
    customer_name = source.customer_name,
    city = source.city,
    signup_date = source.signup_date,
    _batch_id = source._batch_id,
    _source = source._source,
    _loaded_at = source._loaded_at
WHEN NOT MATCHED THEN INSERT (
    customer_id,
    customer_name,
    city,
    signup_date,
    _batch_id,
    _source,
    _loaded_at
) VALUES (
    source.customer_id,
    source.customer_name,
    source.city,
    source.signup_date,
    source._batch_id,
    source._source,
    source._loaded_at
)
