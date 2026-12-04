# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

try:
    CATALOGO = dbutils.widgets.get("catalog") or "workspace"
except Exception:
    CATALOGO = "workspace"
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
