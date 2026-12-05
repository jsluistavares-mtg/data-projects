-- grão: uma linha por order_date
-- chave: order_date
-- origem: gold_sales_fct_orders
-- receita líquida do dia. Não lê a bronze.

SELECT
    order_date,
    cast(count(*) AS bigint) AS order_count,
    cast(sum(amount_brl) AS decimal(18, 2)) AS amount_brl,
    cast(sum(paid_amount_brl) AS decimal(18, 2)) AS paid_amount_brl,
    cast(sum(refund_amount_brl) AS decimal(18, 2)) AS refund_amount_brl,
    cast(sum(net_amount_brl) AS decimal(18, 2)) AS net_amount_brl,
    current_timestamp() AS _loaded_at,
    '__BATCH_ID__' AS _batch_id,
    'gold_sales_fct_orders' AS _source
FROM delta.`__GOLD_SALES_FCT_ORDERS__`
WHERE order_date BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
GROUP BY order_date
