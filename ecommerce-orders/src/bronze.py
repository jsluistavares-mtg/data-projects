"""Carga da bronze: o arquivo como chegou, numa partição de load_date."""

from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp, lit

from src.config import Run
from src.schemas import SOURCE_FILES


def load_bronze(spark, run: Run) -> None:
    for table, (filename, schema) in SOURCE_FILES.items():
        source = run.batch_dir / filename
        if not source.is_file():
            raise FileNotFoundError(f"arquivo de origem ausente: {source}")
        landed = (
            spark.read.option("header", True)
            .option("mode", "FAILFAST")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
            .option("dateFormat", "yyyy-MM-dd")
            .schema(schema)
            .csv(source.as_posix())
            .select(
                *schema.fieldNames(),
                lit(run.date_to).cast("date").alias("load_date"),
                current_timestamp().alias("_loaded_at"),
                lit(run.batch_id).alias("_batch_id"),
                lit(filename).alias("_source"),
            )
            .coalesce(1)
        )
        destination = run.table_path("bronze", table)
        writer = landed.write.format("delta").mode("overwrite")
        if DeltaTable.isDeltaTable(spark, destination):
            writer = writer.option("replaceWhere", f"load_date = '{run.date_to}'")
        else:
            writer = writer.partitionBy("load_date")
        writer.save(destination)
        count = spark.read.format("delta").load(destination).where(
            f"load_date = '{run.date_to}'"
        ).count()
        print(f"bronze {table}: {count} linhas na particao load_date={run.date_to}")
