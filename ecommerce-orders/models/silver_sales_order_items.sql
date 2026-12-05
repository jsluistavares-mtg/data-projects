-- grão: uma linha por item de pedido
-- chave: order_item_id
-- origem: bronze_sales_order_items
-- amount_brl = quantity * unit_price_brl
-- o extrato do item não traz data de negócio; a partição lida é load_date na janela

MERGE INTO delta.`__SILVER_SALES_ORDER_ITEMS__` AS target
USING (
    SELECT
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price_brl,
        cast(quantity * unit_price_brl AS decimal(18, 2)) AS amount_brl,
        _batch_id,
        _source,
        current_timestamp() AS _loaded_at
    FROM (
        SELECT
            order_item_id,
            order_id,
            product_id,
            quantity,
            unit_price_brl,
            _batch_id,
            _source,
            row_number() OVER (
                PARTITION BY order_item_id
                ORDER BY load_date DESC
            ) AS _rn
        FROM delta.`__BRONZE_SALES_ORDER_ITEMS__`
        WHERE load_date <= date '__TO_DATE__'
          AND load_date >= date '__EFFECTIVE_FROM__'
    ) AS ranked
    WHERE _rn = 1
) AS source
ON target.order_item_id = source.order_item_id
WHEN MATCHED AND (
    target.order_id <> source.order_id
    OR target.product_id <> source.product_id
    OR target.quantity <> source.quantity
    OR target.unit_price_brl <> source.unit_price_brl
    OR target.amount_brl <> source.amount_brl
) THEN UPDATE SET
    order_id = source.order_id,
    product_id = source.product_id,
    quantity = source.quantity,
    unit_price_brl = source.unit_price_brl,
    amount_brl = source.amount_brl,
    _batch_id = source._batch_id,
    _source = source._source,
    _loaded_at = source._loaded_at
WHEN NOT MATCHED THEN INSERT (
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price_brl,
    amount_brl,
    _batch_id,
    _source,
    _loaded_at
) VALUES (
    source.order_item_id,
    source.order_id,
    source.product_id,
    source.quantity,
    source.unit_price_brl,
    source.amount_brl,
    source._batch_id,
    source._source,
    source._loaded_at
)
