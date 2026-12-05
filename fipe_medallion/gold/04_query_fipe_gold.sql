-- Databricks notebook source
-- Variáveis de ambiente (prod: schema_gold = 'gold' | dev: schema_gold = 'dev_gold')
DECLARE OR REPLACE VARIABLE catalog_name STRING DEFAULT 'workspace';

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE schema_gold STRING DEFAULT 'gold';

-- COMMAND ----------

USE CATALOG IDENTIFIER(catalog_name);

-- COMMAND ----------

USE SCHEMA IDENTIFIER(schema_gold);

-- COMMAND ----------

-- Consulta analítica da camada Gold: preço FIPE do mês de referência mais recente por veículo
SELECT
  code_fipe,
  brand,
  model,
  model_year,
  fuel,
  fuel_acronym,
  price_brl,
  reference_month,
  reference_date,
  updated_at
FROM fipe_preco_atual
ORDER BY reference_date DESC, price_brl DESC;

-- COMMAND ----------

-- Resumo por marca (quantidade de veículos e faixa de preço)
SELECT
  brand,
  COUNT(*) AS total_veiculos,
  MIN(price_brl) AS menor_preco_brl,
  ROUND(AVG(price_brl), 2) AS preco_medio_brl,
  MAX(price_brl) AS maior_preco_brl,
  MAX(reference_date) AS ultimo_mes_referencia,
  MAX(updated_at) AS ultima_atualizacao
FROM fipe_preco_atual
GROUP BY brand
ORDER BY preco_medio_brl DESC;
