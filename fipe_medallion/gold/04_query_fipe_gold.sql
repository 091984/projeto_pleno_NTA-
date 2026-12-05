-- Databricks notebook source
-- Variável de catálogo (ajuste conforme o ambiente: dev/prod)
DECLARE OR REPLACE VARIABLE catalog_name STRING DEFAULT 'workspace';

-- COMMAND ----------

USE CATALOG IDENTIFIER(catalog_name);

-- COMMAND ----------

-- Consulta analítica da camada Gold: preço FIPE mais recente por veículo
SELECT
  code_fipe,
  brand,
  model,
  model_year,
  fuel,
  fuel_acronym,
  price_brl,
  reference_month,
  updated_at
FROM gold.fipe_preco_atual
ORDER BY price_brl DESC;

-- COMMAND ----------

-- Resumo por marca (quantidade de veículos e faixa de preço)
SELECT
  brand,
  COUNT(*) AS total_veiculos,
  MIN(price_brl) AS menor_preco_brl,
  ROUND(AVG(price_brl), 2) AS preco_medio_brl,
  MAX(price_brl) AS maior_preco_brl,
  MAX(updated_at) AS ultima_atualizacao
FROM gold.fipe_preco_atual
GROUP BY brand
ORDER BY preco_medio_brl DESC;
