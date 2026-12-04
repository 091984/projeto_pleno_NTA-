-- Databricks notebook source
-- Tabela de controle: veículos configurados para consulta na API FIPE
SELECT
  vehicle_type,
  brand_id,
  model_id,
  year_id,
  descricao,
  ativo,
  created_at
FROM workspace.bronze.fipe_veiculos_config
ORDER BY ativo DESC, brand_id, model_id, year_id;

-- COMMAND ----------

-- Camada Bronze: registros brutos ingeridos via Auto Loader (mais recentes primeiro)
SELECT
  codeFipe,
  brand,
  model,
  modelYear,
  fuel,
  fuelAcronym,
  price,
  referenceMonth,
  vehicleType,
  _rescued_data,
  _ingested_at,
  _source_file
FROM workspace.bronze.fipe_preco
ORDER BY _ingested_at DESC, brand, model;

-- COMMAND ----------

-- Auditoria de ingestão por arquivo da Landing Zone
SELECT
  _source_file,
  COUNT(*) AS total_registros,
  COUNT(DISTINCT codeFipe) AS modelos_distintos,
  SUM(CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END) AS registros_resgatados,
  MAX(_ingested_at) AS ingerido_em
FROM workspace.bronze.fipe_preco
GROUP BY _source_file
ORDER BY ingerido_em DESC;
