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
SILVER_TABLE = f"{CATALOGO}.silver.fipe_preco"
GOLD_TABLE = f"{CATALOGO}.gold.fipe_preco_atual"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold")

# COMMAND ----------

gold_df = (
    spark.table(SILVER_TABLE)
    .withColumn(
        "_row_number",
        F.row_number().over(
            Window.partitionBy("code_fipe", "model_year", "fuel_acronym").orderBy(
                F.col("_ingested_at").desc()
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
        F.col("_ingested_at").alias("updated_at"),
    )
    .orderBy("brand", "model", "model_year")
)

gold_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(GOLD_TABLE)
