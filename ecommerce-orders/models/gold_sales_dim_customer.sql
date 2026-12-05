-- grão: uma linha por cliente
-- chave: customer_id
-- origem: silver_sales_customers
-- atributo vigente. Esta tabela não guarda histórico de cidade.

SELECT
    customer_id,
    customer_name,
    city,
    signup_date,
    current_timestamp() AS _loaded_at,
    '__BATCH_ID__' AS _batch_id,
    'silver_sales_customers' AS _source
FROM delta.`__SILVER_SALES_CUSTOMERS__`
