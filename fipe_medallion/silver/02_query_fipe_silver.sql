-- Databricks notebook source
-- Variáveis de ambiente (prod: schema_silver = 'silver' | dev: schema_silver = 'dev_silver')
DECLARE OR REPLACE VARIABLE catalog_name STRING DEFAULT 'workspace';

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE schema_silver STRING DEFAULT 'silver';

-- COMMAND ----------

USE CATALOG IDENTIFIER(catalog_name);

-- COMMAND ----------

USE SCHEMA IDENTIFIER(schema_silver);

-- COMMAND ----------

-- Camada Silver: registros limpos, tipados e deduplicados por mês de referência
SELECT
  vehicle_type,
  code_fipe,
  brand,
  model,
  model_year,
  fuel,
  fuel_acronym,
  price_brl,
  reference_month,
  reference_date,
  _ingested_at,
  _source_file
FROM fipe_preco
ORDER BY reference_date DESC, price_brl DESC;

-- COMMAND ----------

-- Resumo e validação de qualidade por marca e mês de referência
SELECT
  reference_date,
  reference_month,
  brand,
  COUNT(*) AS total_veiculos,
  SUM(CASE WHEN price_brl IS NULL OR code_fipe IS NULL OR reference_date IS NULL THEN 1 ELSE 0 END) AS registros_invalidos,
  MIN(price_brl) AS menor_preco_brl,
  ROUND(AVG(price_brl), 2) AS preco_medio_brl,
  MAX(price_brl) AS maior_preco_brl,
  MAX(_ingested_at) AS ultima_ingestao
FROM fipe_preco
GROUP BY reference_date, reference_month, brand
ORDER BY reference_date DESC, preco_medio_brl DESC;
