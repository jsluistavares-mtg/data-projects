"""Carga da silver: MERGE pela chave, com deduplicação na janela."""

from delta.tables import DeltaTable

from src.config import SILVER_TABLES, Run
from src.schemas import SILVER_SCHEMAS
from src.sql import execute_model


def _ensure_table(spark, path: str, schema) -> None:
    if DeltaTable.isDeltaTable(spark, path):
        return
    spark.createDataFrame([], schema).write.format("delta").mode("overwrite").save(path)


def load_silver(spark, run: Run) -> None:
    for table in SILVER_TABLES:
        _ensure_table(spark, run.table_path("silver", table), SILVER_SCHEMAS[table])
    replacements = run.replacements()
    for table in SILVER_TABLES:
        execute_model(spark, f"{table}.sql", replacements)
        count = spark.read.format("delta").load(run.table_path("silver", table)).count()
        print(f"silver {table}: {count} linhas")
