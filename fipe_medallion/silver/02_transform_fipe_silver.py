# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import json
import os
from itertools import chain

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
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


ENVIRONMENT = get_param("environment", "DATABRICKS_ENV", "prod")
CATALOGO = get_param("catalog", "DATABRICKS_CATALOG", "workspace")
SCHEMA_BRONZE = get_param("schema_bronze", "DATABRICKS_SCHEMA_BRONZE", "bronze")
SCHEMA_SILVER = get_param("schema_silver", "DATABRICKS_SCHEMA_SILVER", "silver")
LOAD_TYPE = get_param("load_type", "FIPE_LOAD_TYPE", "regular").strip().lower()

BRONZE_TABLE = f"{CATALOGO}.{SCHEMA_BRONZE}.fipe_preco"
ALERTS_TABLE = f"{CATALOGO}.{SCHEMA_BRONZE}.fipe_alertas_carga"
SILVER_TABLE = f"{CATALOGO}.{SCHEMA_SILVER}.fipe_preco"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA_SILVER}")

# COMMAND ----------

MESES_PT = {
    "janeiro": 1,
    "fevereiro": 2,
    "marco": 3,
    "março": 3,
    "abril": 4,
    "maio": 5,
    "junho": 6,
    "julho": 7,
    "agosto": 8,
    "setembro": 9,
    "outubro": 10,
    "novembro": 11,
    "dezembro": 12,
}
mes_map = F.create_map(*chain.from_iterable((F.lit(k), F.lit(v)) for k, v in MESES_PT.items()))

ref_mes_nome = F.lower(F.split(F.trim(F.col("referenceMonth")), " ").getItem(0))
ref_mes_num = mes_map[ref_mes_nome]
ref_ano_num = F.expr("try_cast(regexp_extract(trim(referenceMonth), '([0-9]{4})$', 1) AS INT)")
reference_date = F.when(
    ref_ano_num.isNotNull() & ref_mes_num.isNotNull(),
    F.make_date(ref_ano_num, ref_mes_num, F.lit(1)),
)

preco_brl = F.expr(
    "try_cast(regexp_replace(regexp_replace(price, '[^0-9,]', ''), ',', '.') AS DECIMAL(18,2))"
)

base_df = spark.table(BRONZE_TABLE).select(
    F.expr("try_cast(vehicleType AS INT)").alias("vehicle_type"),
    F.col("codeFipe").alias("code_fipe"),
    F.col("brand").alias("brand"),
    F.col("model").alias("model"),
    F.expr("try_cast(modelYear AS INT)").alias("model_year"),
    F.col("fuel").alias("fuel"),
    F.col("fuelAcronym").alias("fuel_acronym"),
    preco_brl.alias("price_brl"),
    F.col("referenceMonth").alias("reference_month"),
    reference_date.alias("reference_date"),
    F.col("_ingested_at"),
    F.col("_source_file"),
)

valid_cond = (
    F.col("code_fipe").isNotNull()
    & F.col("model_year").isNotNull()
    & F.col("price_brl").isNotNull()
    & (F.col("price_brl") > 0)
)

qualidade = base_df.agg(
    F.sum(F.when(~valid_cond, 1).otherwise(0)).alias("descartados"),
    F.sum(F.when(valid_cond & F.col("reference_date").isNull(), 1).otherwise(0)).alias(
        "sem_reference_date"
    ),
).collect()[0]

silver_df = (
    base_df.filter(valid_cond)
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

# Registra alertas de qualidade na tabela de auditoria se houver descartes ou datas nao reconhecidas
alertas_silver = []
if (qualidade.descartados or 0) > 0:
    alertas_silver.append(
        (
            "WARNING",
            "REGISTROS_DESCARTADOS_SILVER",
            f"{qualidade.descartados} registros descartados por chave ou preco invalido na Silver.",
            {"descartados": int(qualidade.descartados), "silver_table": SILVER_TABLE},
        )
    )
if (qualidade.sem_reference_date or 0) > 0:
    alertas_silver.append(
        (
            "WARNING",
            "MES_REFERENCIA_INVALIDO",
            f"{qualidade.sem_reference_date} registros sem parse valido de reference_month.",
            {"sem_reference_date": int(qualidade.sem_reference_date), "silver_table": SILVER_TABLE},
        )
    )

if alertas_silver and spark.catalog.tableExists(ALERTS_TABLE):
    schema_alerta = StructType(
        [
            StructField("environment", StringType(), False),
            StructField("layer", StringType(), False),
            StructField("load_type", StringType(), False),
            StructField("severity", StringType(), False),
            StructField("alert_code", StringType(), False),
            StructField("message", StringType(), False),
            StructField("details_json", StringType(), True),
        ]
    )
    rows = [
        (ENVIRONMENT, "silver", LOAD_TYPE, sev, code, msg, json.dumps(det, ensure_ascii=False))
        for sev, code, msg, det in alertas_silver
    ]
    (
        spark.createDataFrame(rows, schema=schema_alerta)
        .withColumn("event_ts", F.current_timestamp())
        .select(
            "event_ts",
            "environment",
            "layer",
            "load_type",
            "severity",
            "alert_code",
            "message",
            "details_json",
        )
        .write.format("delta")
        .mode("append")
        .saveAsTable(ALERTS_TABLE)
    )
