-- grão: uma linha por pedido
-- chave: order_id
-- origem: silver_sales_orders, silver_sales_order_items, silver_sales_payments, silver_sales_refunds
-- net_amount_brl = paid_amount_brl - refund_amount_brl
-- paid_amount_brl soma só pagamento com status paid
-- esta fato não responde margem, frete, imposto nem receita líquida por categoria

SELECT
    o.order_id,
    o.customer_id,
    o.order_date,
    o.status,
    cast(coalesce(i.amount_brl, 0) AS decimal(18, 2)) AS amount_brl,
    cast(coalesce(p.paid_amount_brl, 0) AS decimal(18, 2)) AS paid_amount_brl,
    cast(coalesce(r.refund_amount_brl, 0) AS decimal(18, 2)) AS refund_amount_brl,
    cast(
        coalesce(p.paid_amount_brl, 0) - coalesce(r.refund_amount_brl, 0)
        AS decimal(18, 2)
    ) AS net_amount_brl,
    current_timestamp() AS _loaded_at,
    '__BATCH_ID__' AS _batch_id,
    'silver_sales_orders' AS _source
FROM (
    SELECT order_id, customer_id, order_date, status
    FROM delta.`__SILVER_SALES_ORDERS__`
    WHERE order_date BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
) AS o
LEFT JOIN (
    SELECT items.order_id, sum(items.amount_brl) AS amount_brl
    FROM delta.`__SILVER_SALES_ORDER_ITEMS__` AS items
    INNER JOIN (
        SELECT order_id
        FROM delta.`__SILVER_SALES_ORDERS__`
        WHERE order_date BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
    ) AS orders
        ON orders.order_id = items.order_id
    GROUP BY items.order_id
) AS i
    ON i.order_id = o.order_id
LEFT JOIN (
    SELECT payments.order_id, sum(payments.amount_brl) AS paid_amount_brl
    FROM delta.`__SILVER_SALES_PAYMENTS__` AS payments
    INNER JOIN (
        SELECT order_id
        FROM delta.`__SILVER_SALES_ORDERS__`
        WHERE order_date BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
    ) AS orders
        ON orders.order_id = payments.order_id
    WHERE payments.status = 'paid'
    GROUP BY payments.order_id
) AS p
    ON p.order_id = o.order_id
LEFT JOIN (
    SELECT refunds.order_id, sum(refunds.amount_brl) AS refund_amount_brl
    FROM delta.`__SILVER_SALES_REFUNDS__` AS refunds
    INNER JOIN (
        SELECT order_id
        FROM delta.`__SILVER_SALES_ORDERS__`
        WHERE order_date BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
    ) AS orders
        ON orders.order_id = refunds.order_id
    GROUP BY refunds.order_id
) AS r
    ON r.order_id = o.order_id
