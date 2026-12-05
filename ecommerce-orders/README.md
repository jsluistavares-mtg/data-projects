# Pedidos: receita líquida com pagamento atrasado

Uma operação de e-commerce precisa da receita líquida por dia. O valor do pedido entra na conta, o que não foi pago sai, e o reembolso sai de novo. Pagamento e reembolso chegam depois do pedido. Reprocessar o mesmo intervalo não pode duplicar linha.

Dono: autor deste repositório. Fonte: dado sintético gerado por este projeto, semente `20260107`. Não há dataset externo nem licença de terceiro.

## Como reproduzir

Pré-requisito: Python 3.11+ e Temurin JDK 21. O job usa `JAVA_HOME` quando a variável existe. Sem ela, procura um JDK em `%LOCALAPPDATA%\jdks` e em `C:\Program Files\Eclipse Adoptium`.

No Windows, o PySpark 4.2 (Hadoop 3.5) chama `winutils.exe` na subida para ajustar a permissão dos jars. O executável não entra no repositório. O job usa `HADOOP_HOME` quando `bin\winutils.exe` existe. Sem a variável, procura `%LOCALAPPDATA%\hadoop-3.5.0`. A build compatível com este Hadoop é a do projeto [notepass/hadoop-native-win-libs](https://github.com/notepass/hadoop-native-win-libs/releases/tag/rel/release-3.5.0), tag `rel/release-3.5.0`. Não é um artefato publicado pela Apache.

Na primeira execução o Spark baixa o jar do Delta Lake correspondente ao `delta-spark` fixado. Essa descarga precisa de rede uma vez; o cache do Ivy reutiliza o arquivo depois.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install pyspark==4.2.0 delta-spark==4.4.1 pytest==8.3.5
python -m src.generate
python -m src.load --from 2026-01-01 --to 2026-01-07 --batch-dir data/samples/batch_2026-01-07
python -m src.load --from 2026-01-08 --to 2026-01-08 --batch-dir data/samples/batch_2026-01-08
pytest
```

`LAKE_PATH` e `LATE_DAYS` vêm do ambiente. Vazios no [`.env.example`](.env.example) significam `./lake` e 3 dias. O lake gerado não entra no repositório.

## Fontes

Cada lote é um diretório de CSV com cabeçalho: `customers.csv`, `products.csv`, `orders.csv`, `order_items.csv`, `payments.csv`, `refunds.csv`.

- `batch_2026-01-07`: 200 pedidos de 01 a 07/01/2026. Um a cada dez pedidos, com data entre 05 e 07/01, fica sem pagamento.
- `batch_2026-01-08`: 20 pedidos do dia 08/01, o pagamento dos pedidos que tinham ficado em aberto, um reembolso do pedido `ord_0006` (07/01) e a cidade vigente de `cus_0000`.

O comando grava o diretório `--batch-dir` na partição `load_date = --to`. Rodar de novo o mesmo comando regrava só essa partição.

## Camadas

```text
CSV sintético
  -> bronze Delta, partição load_date, sem regra de negócio
  -> silver Delta, MERGE pela chave, uma entidade por tabela
  -> teste de chave e de referência
  -> gold Delta, fatos reescritos no intervalo efetivo
  -> SQL de consumo da receita líquida diária
```

Frescor: lote diário. Atraso configurável, padrão 3 dias (`LATE_DAYS`).

Volume de referência: 220 pedidos nos dois lotes. O Spark roda em `local[*]`, com 4 partições de shuffle. Esse volume não pede cluster.

A janela efetiva é `order_date` de `--from - LATE_DAYS` até `--to`. O segundo comando pede só 08/01 e, com 3 dias de atraso, reescreve a gold de 05/01 a 08/01. 01/01 a 04/01 ficam como estavam. O log imprime esse intervalo. Cada escrita de bronze e gold usa `coalesce(1)` no mesmo job. Não há um segundo job de `OPTIMIZE`: um arquivo por partição desta amostra não muda o contrato.

Filtro antes do join: a silver de pedidos, pagamentos e reembolsos lê a bronze com `load_date <= --to` e o dia de negócio dentro da janela. A gold parte dos pedidos dessa janela e só então junta item, pagamento e reembolso.

### Bronze

Uma linha por registro do arquivo. Partição `load_date`. Colunas de auditoria `_loaded_at`, `_batch_id`, `_source`. O esquema da leitura está em [`src/schemas.py`](src/schemas.py); a carga não infere tipo da amostra.

### Silver

Entidade em 3FN. O `MERGE` deduplica pela chave e fica com a maior `load_date`. Cliente e produto são SCD1: vale o atributo do lote mais recente com `load_date <= --to`. Não há histórico de cidade.

| Tabela | Grão | Chave |
| --- | --- | --- |
| `silver_sales_customers` | um cliente | `customer_id` |
| `silver_sales_products` | um produto | `product_id` |
| `silver_sales_orders` | um pedido | `order_id` |
| `silver_sales_order_items` | um item | `order_item_id` |
| `silver_sales_payments` | um pagamento | `payment_id` |
| `silver_sales_refunds` | um reembolso | `refund_id` |

`order_date`, `payment_date` e `refund_date` são o dia de negócio do timestamp, em UTC. `amount_brl` do item é `quantity * unit_price_brl`. O extrato de item não traz data de negócio; a silver lê a partição `load_date` da janela.

A chave não nula e única é o contrato. O teste de qualidade aplica essa nulidade antes da gold. O arquivo físico aceita a expressão do Spark, que marca coluna calculada como nullable.

### Gold

| Tabela | Grão | Chave | O que responde |
| --- | --- | --- | --- |
| `gold_sales_dim_customer` | um cliente | `customer_id` | atributo vigente |
| `gold_sales_dim_product` | um produto | `product_id` | produto e categoria vigentes |
| `gold_sales_fct_order_items` | um item | `order_item_id` | valor bruto da linha |
| `gold_sales_fct_orders` | um pedido | `order_id` | pago, reembolso e receita líquida |
| `gold_sales_fct_daily_revenue` | um dia | `order_date` | receita líquida do dia |

`net_amount_brl = paid_amount_brl - refund_amount_brl`. `paid_amount_brl` soma pagamento com status `paid`. Pedido sem pagamento fica com líquido zero. A fato de item não rateia pagamento nem reembolso. O mart diário lê `gold_sales_fct_orders`, não a bronze.

Dimensões são reescritas por inteiro a cada comando: a cardinalidade cabe num full refresh e o README registra essa escolha. Fatos usam `replaceWhere` em `order_date` na janela efetiva.

Colunas de auditoria nas três camadas: `_loaded_at`, `_batch_id`, `_source`. `_loaded_at` é o relógio do job. O resto da linha, no mesmo intervalo e na mesma entrada, não muda.

## O que a tabela não responde

- Receita líquida por categoria, canal, margem, frete ou imposto.
- Histórico da cidade do cliente. A dimensão é o atributo vigente.
- Estoque, cancelamento sem reembolso e rateio do reembolso no item.
- `status` do pedido não entra na conta. A receita sai de pagamento e reembolso.

A consulta de consumo está em [`models/consumption_daily_net_revenue.sql`](models/consumption_daily_net_revenue.sql). Valor bruto por categoria é o join de `gold_sales_fct_order_items` com `gold_sales_dim_product`, e esse número não é receita líquida.

## Falha e reprocessamento

O comando é `python -m src.load --from YYYY-MM-DD --to YYYY-MM-DD --batch-dir <lote>`.

- CSV fora do esquema: a mensagem começa com `falha na bronze` e cita o intervalo. Silver e gold daquele comando não rodam. A partição gold anterior permanece.
- `MERGE` da silver quebrado: `falha na silver` e o intervalo efetivo. A gold não é escrita.
- Chave nula, chave duplicada, referência órfã ou nenhum pedido no intervalo pedido: `qualidade falhou na silver; intervalo <efetivo> nao foi publicado na gold`. A gold anterior permanece.
- A gold também recusa chave duplicada no dataframe, antes de gravar o intervalo.

O mesmo comando reprocessa o intervalo. Não é preciso editar código. Reprocessar um `--to` antigo regrava a dimensão com o atributo vigente até aquela data (`load_date <= --to`).

Regra, modelo e teste:

- Receita líquida igual a pago menos reembolso: `gold_sales_fct_orders` e `gold_sales_fct_daily_revenue`. Teste `test_keys_are_unique_and_net_matches_paid_minus_refund`.
- Pagamento atrasado dentro de `LATE_DAYS` muda o líquido do dia do pedido e não duplica `order_id`. O dia anterior à janela fica intacto. Teste `test_late_batch_updates_net_without_duplicate_orders`.
- Repetir o intervalo devolve as mesmas colunas de negócio. Teste `test_rerun_same_interval_is_idempotent`.
- Chave duplicada na silver interrompe a gold. Teste `test_duplicate_silver_key_blocks_gold`.

## Decisão

Data: 2026-12-03. Contexto: demonstrar lakehouse (Spark SQL, Delta ACID, `MERGE`, overwrite de partição) num projeto que roda na máquina.

Escolha: PySpark 4.2.0 e delta-spark 4.4.1, tabelas Delta em pasta local (`LAKE_PATH`), catálogo da sessão. A transformação versionada fica em [`models`](models). O esquema explícito fica em [`src/schemas.py`](src/schemas.py).

Alternativas dispensadas:

- DuckDB com Parquet e dbt. Cumpre o mesmo contrato analítico com menos operação. Fica de fora porque este projeto existe para exercitar Spark e Delta.
- Databricks ou um warehouse cloud. Exige conta e deixa compute ligado sem uso para esta amostra.

Custo de operar: JDK 21 na máquina, CPU local durante o job, disco em `lake/`. Nada fica ligado com a carga parada. No Windows a sessão aponta `HADOOP_HOME` para o `winutils.exe` do Hadoop 3.5 e usa `RawLocalFileSystem` na escrita local. O log do Delta continua sendo a transação da tabela. O `winutils.exe` fica fora do repositório.

Fora desta versão: Airflow ou Dagster, streaming, Unity Catalog, dbt-spark, dashboard, SCD2 e um job separado de `OPTIMIZE`. O mesmo comando é o que um orquestrador chamaria.
