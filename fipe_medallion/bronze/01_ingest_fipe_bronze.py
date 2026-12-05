# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import json
import os
import time
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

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
SCHEMA_GOLD = get_param("schema_gold", "DATABRICKS_SCHEMA_GOLD", "gold")
VOLUME_NAME = get_param("volume_name", "FIPE_VOLUME_NAME", "fipe_files")
API_BASE_URL = get_param("api_base_url", "FIPE_API_BASE_URL", "https://fipe.api.br/api/v2").rstrip("/")
FIPE_SECRET_SCOPE = get_param("fipe_secret_scope", "FIPE_SECRET_SCOPE", "")
FIPE_SECRET_KEY = get_param("fipe_secret_key", "FIPE_SECRET_KEY", "")
LOAD_TYPE = get_param("load_type", "FIPE_LOAD_TYPE", "regular").strip().lower()
FAIL_ON_SPECIAL_LOAD = (
    get_param("fail_on_special_load", "FIPE_FAIL_ON_SPECIAL_LOAD", "false").strip().lower() == "true"
)

FIPE_API_TOKEN = os.getenv("FIPE_API_TOKEN", "")
if not FIPE_API_TOKEN and FIPE_SECRET_SCOPE and FIPE_SECRET_KEY:
    try:
        FIPE_API_TOKEN = dbutils.secrets.get(scope=FIPE_SECRET_SCOPE, key=FIPE_SECRET_KEY)
    except Exception:
        FIPE_API_TOKEN = ""

CONFIG_TABLE = f"{CATALOGO}.{SCHEMA_BRONZE}.fipe_veiculos_config"
BRONZE_TABLE = f"{CATALOGO}.{SCHEMA_BRONZE}.fipe_preco"
ALERTS_TABLE = f"{CATALOGO}.{SCHEMA_BRONZE}.fipe_alertas_carga"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA_BRONZE}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA_SILVER}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA_GOLD}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{SCHEMA_BRONZE}.{VOLUME_NAME}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CONFIG_TABLE} (
    vehicle_type STRING,
    brand_id STRING,
    model_id STRING,
    year_id STRING,
    descricao STRING,
    ativo BOOLEAN,
    created_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ALERTS_TABLE} (
    event_ts TIMESTAMP,
    environment STRING,
    layer STRING,
    load_type STRING,
    severity STRING,
    alert_code STRING,
    message STRING,
    details_json STRING
) USING DELTA
""")

VOLUME_PATH = f"/Volumes/{CATALOGO}/{SCHEMA_BRONZE}/{VOLUME_NAME}"
LANDING_PATH = f"{VOLUME_PATH}/landing"
SCHEMA_PATH = f"{VOLUME_PATH}/schemas/bronze"
CHECKPOINT_PATH = f"{VOLUME_PATH}/checkpoints/bronze"


def registrar_alertas(alertas: list[tuple[str, str, str, dict]]) -> None:
    """Persiste alertas de cargas especiais/anomalias na tabela Delta de auditoria."""
    if not alertas:
        return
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
        (
            ENVIRONMENT,
            "bronze",
            LOAD_TYPE,
            sev,
            code,
            msg,
            json.dumps(details, ensure_ascii=False),
        )
        for sev, code, msg, details in alertas
    ]
    df_alertas = (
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
    )
    df_alertas.write.format("delta").mode("append").saveAsTable(ALERTS_TABLE)


# COMMAND ----------

# Seed inicial da tabela de controle (executado apenas quando a tabela estiver vazia).
# Para adicionar ou desativar veiculos sem editar codigo, use INSERT/UPDATE em fipe_veiculos_config.
VEICULOS_INICIAIS = [
    ("cars", "56", "9984", "2025-6", "Toyota Corolla Altis 1.8 16V Aut. (Hibrido)", True),
    ("cars", "21", "10754", "2027-5", "Fiat Fastback 1.0 200 Turbo Flex Aut", True),
    ("cars", "59", "10110", "2026-5", "VW Polo Highline TSI 1.0 Flex 12V Aut.", True),
    ("cars", "25", "7898", "2018-5", "Honda HR-V Touring 1.8 Flexone 16V 5p Aut.", True),
    ("cars", "26", "9619", "2024-5", "Hyundai HB20 Platinum Plus 1.0 TB Flex 12V Aut.", True),
    ("cars", "23", "8124", "2019-5", "Chevrolet Tracker Premier 1.4 Turbo 16V Flex Aut", True),
]

if spark.table(CONFIG_TABLE).count() == 0:
    seed_schema = StructType(
        [
            StructField("vehicle_type", StringType(), False),
            StructField("brand_id", StringType(), False),
            StructField("model_id", StringType(), False),
            StructField("year_id", StringType(), False),
            StructField("descricao", StringType(), True),
            StructField("ativo", BooleanType(), False),
        ]
    )
    seed_df = spark.createDataFrame(VEICULOS_INICIAIS, schema=seed_schema).withColumn(
        "created_at", F.current_timestamp()
    )
    seed_df.write.format("delta").mode("append").saveAsTable(CONFIG_TABLE)

# COMMAND ----------

MAX_RETRIES = 4
BASE_BACKOFF_SECONDS = 2.0
REQUEST_DELAY_SECONDS = 0.25


def consultar_fipe_com_retry(session: requests.Session, url: str) -> tuple[dict, bool]:
    """Consulta a API FIPE respeitando throttle, rate limit e retry com backoff exponencial.

    Retorna (payload, limite_diario_esgotado) para preservar o ultimo payload 200 OK
    antes de interromper novas chamadas no mesmo dia.
    """
    ultimo_erro = None
    for tentativa in range(1, MAX_RETRIES + 1):
        try:
            response = session.get(url, timeout=30)

            throttle_rem = response.headers.get("x-throttle-remaining")
            ratelimit_rem = response.headers.get("x-ratelimit-remaining")

            if response.status_code == 429 or response.status_code >= 500:
                retry_after = response.headers.get("Retry-After")
                espera = (
                    float(retry_after)
                    if retry_after and retry_after.replace(".", "", 1).isdigit()
                    else BASE_BACKOFF_SECONDS * (2 ** (tentativa - 1))
                )
                ultimo_erro = f"HTTP {response.status_code}: {response.text[:200]}"
                if tentativa < MAX_RETRIES:
                    time.sleep(espera)
                    continue
                response.raise_for_status()

            response.raise_for_status()
            payload = response.json()

            limite_diario_esgotado = (
                ratelimit_rem is not None
                and ratelimit_rem.lstrip("-").isdigit()
                and int(ratelimit_rem) <= 0
            )
            if (
                not limite_diario_esgotado
                and throttle_rem is not None
                and throttle_rem.lstrip("-").isdigit()
                and int(throttle_rem) <= 2
            ):
                time.sleep(5.0)

            return payload, limite_diario_esgotado

        except requests.RequestException as exc:
            ultimo_erro = str(exc)
            if tentativa < MAX_RETRIES:
                time.sleep(BASE_BACKOFF_SECONDS * (2 ** (tentativa - 1)))
                continue
            raise

    raise RuntimeError(f"Falha ao consultar {url}: {ultimo_erro}")


alvos = (
    spark.table(CONFIG_TABLE)
    .filter(F.col("ativo"))
    .select("vehicle_type", "brand_id", "model_id", "year_id", "descricao")
    .collect()
)

if not alvos:
    raise ValueError(f"Nenhum veiculo ativo encontrado em {CONFIG_TABLE}.")

payloads = []
erros = []
limite_diario_atingido = False

with requests.Session() as session:
    headers = {"Accept": "application/json"}
    if FIPE_API_TOKEN:
        headers["X-Subscription-Token"] = FIPE_API_TOKEN
    session.headers.update(headers)
    for idx, alvo in enumerate(alvos):
        url = (
            f"{API_BASE_URL}/{alvo.vehicle_type}/brands/{alvo.brand_id}"
            f"/models/{alvo.model_id}/years/{alvo.year_id}"
        )
        try:
            payload, limite_diario_esgotado = consultar_fipe_com_retry(session, url)
            payloads.append(payload)
            if limite_diario_esgotado and idx < len(alvos) - 1:
                limite_diario_atingido = True
                break
        except Exception as exc:
            erros.append(
                {
                    "vehicle_type": alvo.vehicle_type,
                    "brand_id": alvo.brand_id,
                    "model_id": alvo.model_id,
                    "year_id": alvo.year_id,
                    "descricao": alvo.descricao,
                    "erro": str(exc),
                }
            )
        if idx < len(alvos) - 1:
            time.sleep(REQUEST_DELAY_SECONDS)

if not payloads:
    registrar_alertas(
        [
            (
                "ERROR",
                "FALHA_TOTAL_API",
                "Todas as consultas FIPE falharam na execucao.",
                {"alvos_ativos": len(alvos), "erros": erros},
            )
        ]
    )
    raise RuntimeError(f"Todas as consultas FIPE falharam: {json.dumps(erros, ensure_ascii=False)}")

timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
os.makedirs(LANDING_PATH, exist_ok=True)
batch_file = f"{LANDING_PATH}/fipe_batch_{timestamp}.json"

with open(batch_file, "w", encoding="utf-8") as arquivo:
    for item in payloads:
        arquivo.write(json.dumps(item, ensure_ascii=False) + "\n")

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

rescued_count = (
    spark.table(BRONZE_TABLE)
    .filter((F.col("_source_file") == batch_file) & F.col("_rescued_data").isNotNull())
    .count()
)

alertas_execucao: list[tuple[str, str, str, dict]] = []
alertas_criticos: list[str] = []

if LOAD_TYPE != "regular":
    alertas_execucao.append(
        (
            "WARNING",
            "CARGA_ESPECIAL",
            f"Execucao marcada como carga especial (load_type={LOAD_TYPE}).",
            {"load_type": LOAD_TYPE, "arquivo_landing": batch_file},
        )
    )

if erros:
    alertas_criticos.append("CARGA_PARCIAL")
    alertas_execucao.append(
        (
            "ERROR",
            "CARGA_PARCIAL",
            f"{len(erros)} de {len(alvos)} veiculos falharam durante a ingestao.",
            {"falhas": len(erros), "alvos_ativos": len(alvos), "erros": erros},
        )
    )

if limite_diario_atingido:
    alertas_criticos.append("LIMITE_DIARIO_API")
    alertas_execucao.append(
        (
            "ERROR",
            "LIMITE_DIARIO_API",
            "Limite diario da API FIPE atingido; carga interrompida antes do fim da lista.",
            {"ingeridos": len(payloads), "alvos_ativos": len(alvos)},
        )
    )

if rescued_count > 0:
    alertas_criticos.append("RESCUED_DATA")
    alertas_execucao.append(
        (
            "WARNING",
            "RESCUED_DATA",
            f"Auto Loader resgatou campos inesperados em {rescued_count} registros.",
            {"rescued_count": rescued_count, "arquivo_landing": batch_file},
        )
    )

registrar_alertas(alertas_execucao)

resumo = {
    "environment": ENVIRONMENT,
    "bronze_table": BRONZE_TABLE,
    "load_type": LOAD_TYPE,
    "alvos_ativos": len(alvos),
    "ingeridos_com_sucesso": len(payloads),
    "falhas": len(erros),
    "rescued_count": rescued_count,
    "limite_diario_atingido": limite_diario_atingido,
    "alertas_gerados": [a[1] for a in alertas_execucao],
    "arquivo_landing": batch_file,
    "erros": erros,
}
print(json.dumps(resumo, ensure_ascii=False, indent=2))

if FAIL_ON_SPECIAL_LOAD and alertas_criticos:
    raise RuntimeError(
        f"Alerta critico de carga especial ({', '.join(alertas_criticos)}) em {ENVIRONMENT}. "
        f"Detalhes registrados em {ALERTS_TABLE}."
    )

if "dbutils" in globals():
    dbutils.notebook.exit(json.dumps(resumo, ensure_ascii=False))
