# Databricks notebook source
# COMMAND ----------
import json
import os
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------
CATALOGO = os.getenv("DATABRICKS_CATALOG", "workspace")
VOLUME_NAME = os.getenv("FIPE_VOLUME_NAME", "fipe_files")
API_BASE_URL = os.getenv("FIPE_API_BASE_URL", "https://fipe.api.br/api/v2").rstrip("/")
VEHICLE_TYPE = os.getenv("FIPE_VEHICLE_TYPE", "cars")
BRAND_ID = os.getenv("FIPE_BRAND_ID", "56")
MODEL_ID = os.getenv("FIPE_MODEL_ID", "9984")
YEAR_ID = os.getenv("FIPE_YEAR_ID", "2025-6")
API_URL = f"{API_BASE_URL}/{VEHICLE_TYPE}/brands/{BRAND_ID}/models/{MODEL_ID}/years/{YEAR_ID}"

BRONZE_TABLE = f"{CATALOGO}.bronze.fipe_preco"
SILVER_TABLE = f"{CATALOGO}.silver.fipe_preco"
GOLD_TABLE = f"{CATALOGO}.gold.fipe_preco_atual"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.{VOLUME_NAME}")

VOLUME_PATH = f"/Volumes/{CATALOGO}/bronze/{VOLUME_NAME}"
LANDING_PATH = f"{VOLUME_PATH}/landing"
SCHEMA_PATH = f"{VOLUME_PATH}/schemas/bronze"
CHECKPOINT_PATH = f"{VOLUME_PATH}/checkpoints/bronze"

# COMMAND ----------
response = requests.get(API_URL, timeout=30, headers={"Accept": "application/json"})
response.raise_for_status()
payload = response.json()

timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
os.makedirs(LANDING_PATH, exist_ok=True)

with open(f"{LANDING_PATH}/fipe_{timestamp}.json", "w", encoding="utf-8") as arquivo:
    json.dump(payload, arquivo, ensure_ascii=False)

# COMMAND ----------
bronze_df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.inferColumnTypes", "true")
    .load(LANDING_PATH)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

bronze_query = (
    bronze_df.writeStream.format("delta")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .toTable(BRONZE_TABLE)
)
bronze_query.awaitTermination()

# COMMAND ----------
preco_brl = F.regexp_replace(
    F.regexp_replace(F.col("price"), r"[^0-9,]", ""),
    ",",
    ".",
).cast("decimal(18,2)")

silver_df = (
    spark.table(BRONZE_TABLE)
    .select(
        F.col("vehicleType").cast("int").alias("vehicle_type"),
        F.col("codeFipe").alias("code_fipe"),
        F.col("brand").alias("brand"),
        F.col("model").alias("model"),
        F.col("modelYear").cast("int").alias("model_year"),
        F.col("fuel").alias("fuel"),
        F.col("fuelAcronym").alias("fuel_acronym"),
        preco_brl.alias("price_brl"),
        F.col("referenceMonth").alias("reference_month"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )
    .withColumn(
        "_row_number",
        F.row_number().over(
            Window.partitionBy("code_fipe", "model_year", "reference_month").orderBy(
                F.col("_ingested_at").desc()
            )
        ),
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)

silver_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(SILVER_TABLE)

# COMMAND ----------
gold_df = (
    spark.table(SILVER_TABLE)
    .withColumn(
        "_row_number",
        F.row_number().over(
            Window.partitionBy("code_fipe", "model_year").orderBy(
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
        "price_brl",
        "reference_month",
        F.col("_ingested_at").alias("updated_at"),
    )
)

gold_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(GOLD_TABLE)

