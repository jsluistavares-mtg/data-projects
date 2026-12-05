-- grão: uma linha por produto
-- chave: product_id
-- origem: silver_sales_products
-- a categoria mora no produto. A fato de item guarda só product_id.

SELECT
    product_id,
    product_name,
    category,
    unit_price_brl,
    current_timestamp() AS _loaded_at,
    '__BATCH_ID__' AS _batch_id,
    'silver_sales_products' AS _source
FROM delta.`__SILVER_SALES_PRODUCTS__`
