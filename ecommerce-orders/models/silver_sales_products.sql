-- grão: uma linha por produto
-- chave: product_id
-- origem: bronze_sales_products
-- SCD1: o lote com maior load_date até a data final do comando vence

MERGE INTO delta.`__SILVER_SALES_PRODUCTS__` AS target
USING (
    SELECT
        product_id,
        product_name,
        category,
        unit_price_brl,
        _batch_id,
        _source,
        current_timestamp() AS _loaded_at
    FROM (
        SELECT
            product_id,
            product_name,
            category,
            unit_price_brl,
            _batch_id,
            _source,
            row_number() OVER (
                PARTITION BY product_id
                ORDER BY load_date DESC
            ) AS _rn
        FROM delta.`__BRONZE_SALES_PRODUCTS__`
        WHERE load_date <= date '__TO_DATE__'
    ) AS ranked
    WHERE _rn = 1
) AS source
ON target.product_id = source.product_id
WHEN MATCHED AND (
    target.product_name <> source.product_name
    OR target.category <> source.category
    OR target.unit_price_brl <> source.unit_price_brl
) THEN UPDATE SET
    product_name = source.product_name,
    category = source.category,
    unit_price_brl = source.unit_price_brl,
    _batch_id = source._batch_id,
    _source = source._source,
    _loaded_at = source._loaded_at
WHEN NOT MATCHED THEN INSERT (
    product_id,
    product_name,
    category,
    unit_price_brl,
    _batch_id,
    _source,
    _loaded_at
) VALUES (
    source.product_id,
    source.product_name,
    source.category,
    source.unit_price_brl,
    source._batch_id,
    source._source,
    source._loaded_at
)
