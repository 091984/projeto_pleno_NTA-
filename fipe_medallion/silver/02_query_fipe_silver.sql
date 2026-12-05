-- Databricks notebook source
-- Variável de catálogo (ajuste conforme o ambiente: dev/prod)
DECLARE OR REPLACE VARIABLE catalog_name STRING DEFAULT 'workspace';

-- COMMAND ----------

USE CATALOG IDENTIFIER(catalog_name);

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
  _ingested_at,
  _source_file
FROM silver.fipe_preco
ORDER BY price_brl DESC;

-- COMMAND ----------

-- Resumo e validação de qualidade por marca e mês de referência
SELECT
  reference_month,
  brand,
  COUNT(*) AS total_veiculos,
  SUM(CASE WHEN price_brl IS NULL OR code_fipe IS NULL THEN 1 ELSE 0 END) AS registros_invalidos,
  MIN(price_brl) AS menor_preco_brl,
  ROUND(AVG(price_brl), 2) AS preco_medio_brl,
  MAX(price_brl) AS maior_preco_brl,
  MAX(_ingested_at) AS ultima_ingestao
FROM silver.fipe_preco
GROUP BY reference_month, brand
ORDER BY reference_month DESC, preco_medio_brl DESC;
