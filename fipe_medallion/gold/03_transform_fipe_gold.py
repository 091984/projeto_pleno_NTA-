# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import os

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------


def get_param(widget_name: str, env_var: str, default: str = "") -> str:
    """Resolve parametro via widget Databricks -> variavel de ambiente -> valor padrao."""
    try:
        valor = dbutils.widgets.get(widget_name)
        if valor:
            return valor
    except Exception:
        pass
    return os.getenv(env_var, default) or default


CATALOGO = get_param("catalog", "DATABRICKS_CATALOG", "workspace")
SCHEMA_SILVER = get_param("schema_silver", "DATABRICKS_SCHEMA_SILVER", "silver")
SCHEMA_GOLD = get_param("schema_gold", "DATABRICKS_SCHEMA_GOLD", "gold")

SILVER_TABLE = f"{CATALOGO}.{SCHEMA_SILVER}.fipe_preco"
GOLD_TABLE = f"{CATALOGO}.{SCHEMA_GOLD}.fipe_preco_atual"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA_GOLD}")

# COMMAND ----------

# Prioriza sempre o mes de referencia mais recente (reference_date DESC),
# usando _ingested_at DESC apenas como desempate dentro da mesma competencia.
gold_df = (
    spark.table(SILVER_TABLE)
    .withColumn(
        "_row_number",
        F.row_number().over(
            Window.partitionBy("code_fipe", "model_year", "fuel_acronym").orderBy(
                F.col("reference_date").desc_nulls_last(),
                F.col("_ingested_at").desc(),
            )
        ),
    )
    .filter(F.col("_row_number") == 1)
    .select(
        "code_fipe",
        "brand",
        "model",
        "model_year",
        "fuel",
        "fuel_acronym",
        "price_brl",
        "reference_month",
        "reference_date",
        F.col("_ingested_at").alias("updated_at"),
    )
    .orderBy("brand", "model", "model_year")
)

gold_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(GOLD_TABLE)
