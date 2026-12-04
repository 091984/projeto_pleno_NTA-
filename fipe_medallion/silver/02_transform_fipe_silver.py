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
BRONZE_TABLE = f"{CATALOGO}.bronze.fipe_preco"
SILVER_TABLE = f"{CATALOGO}.silver.fipe_preco"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")

# COMMAND ----------

preco_brl = F.expr(
    "try_cast(regexp_replace(regexp_replace(price, '[^0-9,]', ''), ',', '.') AS DECIMAL(18,2))"
)

silver_df = (
    spark.table(BRONZE_TABLE)
    .select(
        F.expr("try_cast(vehicleType AS INT)").alias("vehicle_type"),
        F.col("codeFipe").alias("code_fipe"),
        F.col("brand").alias("brand"),
        F.col("model").alias("model"),
        F.expr("try_cast(modelYear AS INT)").alias("model_year"),
        F.col("fuel").alias("fuel"),
        F.col("fuelAcronym").alias("fuel_acronym"),
        preco_brl.alias("price_brl"),
        F.col("referenceMonth").alias("reference_month"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )
    .filter(
        F.col("code_fipe").isNotNull()
        & F.col("model_year").isNotNull()
        & F.col("price_brl").isNotNull()
        & (F.col("price_brl") > 0)
    )
    .withColumn(
        "_row_number",
        F.row_number().over(
            Window.partitionBy(
                "code_fipe", "model_year", "fuel_acronym", "reference_month"
            ).orderBy(F.col("_ingested_at").desc())
        ),
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

silver_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(SILVER_TABLE)
