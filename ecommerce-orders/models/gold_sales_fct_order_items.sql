-- grão: uma linha por item de pedido
-- chave: order_item_id
-- origem: silver_sales_order_items, silver_sales_orders
-- amount_brl é o valor bruto da linha. Esta fato não rateia pagamento nem reembolso.

SELECT
    i.order_item_id,
    i.order_id,
    i.product_id,
    o.customer_id,
    o.order_date,
    i.quantity,
    i.unit_price_brl,
    i.amount_brl,
    current_timestamp() AS _loaded_at,
    '__BATCH_ID__' AS _batch_id,
    'silver_sales_order_items' AS _source
FROM delta.`__SILVER_SALES_ORDER_ITEMS__` AS i
INNER JOIN (
    SELECT order_id, customer_id, order_date
    FROM delta.`__SILVER_SALES_ORDERS__`
    WHERE order_date BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
) AS o
    ON o.order_id = i.order_id
