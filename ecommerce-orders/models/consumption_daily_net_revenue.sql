-- grão: uma linha por order_date
-- chave: order_date
-- origem: gold_sales_fct_daily_revenue
-- responde a receita líquida do dia no intervalo publicado

SELECT
    order_date,
    order_count,
    amount_brl,
    paid_amount_brl,
    refund_amount_brl,
    net_amount_brl
FROM delta.`__GOLD_SALES_FCT_DAILY_REVENUE__`
WHERE order_date BETWEEN date '__EFFECTIVE_FROM__' AND date '__TO_DATE__'
ORDER BY order_date
