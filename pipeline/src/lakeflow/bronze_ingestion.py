"""Camada Bronze — Ingestão incremental via Auto Loader no Lakeflow Declarative Pipelines."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

VOLUME_ROOT = "/Volumes/workspace/olist_raw/landing"

BRONZE_ENTITIES = [
    ("orders", "Pedidos brutos ingeridos incrementalmente do Volume landing"),
    ("order_items", "Itens de pedido brutos ingeridos incrementalmente"),
    ("order_payments", "Pagamentos brutos ingeridos incrementalmente"),
    ("order_reviews", "Avaliações brutas de clientes ingeridas incrementalmente"),
    ("customers", "Cadastro bruto de clientes ingerido incrementalmente"),
    ("sellers", "Cadastro bruto de vendedores (parceiros) ingerido incrementalmente"),
    ("products", "Catálogo bruto de produtos ingerido incrementalmente"),
]


def _read_landing_csv(entity: str) -> DataFrame:
    """Lê arquivos CSV novos de um diretório do Volume usando Auto Loader (cloudFiles)."""
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821 (spark é injetado pelo runtime Lakeflow)
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{VOLUME_ROOT}/{entity}")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def _register_bronze_table(entity: str, comment: str) -> None:
    def _bronze_table() -> DataFrame:
        return _read_landing_csv(entity)

    _bronze_table.__name__ = f"brz_{entity}"
    dp.table(
        name=f"workspace.olist_bronze.brz_{entity}",
        comment=comment,
        table_properties={"quality": "bronze", "source": "olist"},
    )(_bronze_table)


for _entity, _comment in BRONZE_ENTITIES:
    _register_bronze_table(_entity, _comment)
