# Pipeline FIPE — Arquitetura Medallion no Databricks

Pipeline de engenharia de dados no **Databricks** utilizando **Arquitetura Medallion (Bronze, Silver e Gold)** com **Unity Catalog**, **Volumes**, **Auto Loader (`cloudFiles`)** e orquestração via **Lakeflow Jobs** em compute **Serverless**.

Os dados de preços de veículos são coletados da API pública [FIPE API v2](https://fipe.api.br/) a partir de uma tabela de controle no Unity Catalog, permitindo adicionar ou desativar marcas, modelos e anos sem alterar código.

---

## Arquitetura Geral

```mermaid
flowchart LR
    API["API FIPE v2 (fipe.api.br)"] --> B1["01_ingest_fipe_bronze"]
    CFG[("workspace.bronze.fipe_veiculos_config")] --> B1
    B1 --> VOL["Volume Landing\n/Volumes/workspace/bronze/fipe_files/landing"]
    VOL -->|"Auto Loader (cloudFiles)"| BRZ[("Bronze\nworkspace.bronze.fipe_preco")]
    BRZ --> S1["02_transform_fipe_silver"]
    S1 --> SLV[("Silver\nworkspace.silver.fipe_preco")]
    SLV --> G1["03_transform_fipe_gold"]
    G1 --> GLD[("Gold\nworkspace.gold.fipe_preco_atual")]
```

---

## Estrutura do Projeto

### Repositório Local e Databricks Workspace
No Databricks Workspace, os notebooks ficam em `/Users/jonatasmachado@gmail.com/fipe_medallion/`:

```text
Projeto Pleno/
├── README.md
├── databricks.yml                              # Configuração principal do bundle (DABs)
├── resources/
│   └── fipe_medallion.job.yml                  # Definição declarativa do Lakeflow Job
├── fipe_medallion_databricks.py                # Versão original monolítica (referência)
└── fipe_medallion/
    ├── bronze/
    │   ├── 01_ingest_fipe_bronze.py            # Ingestão da API FIPE + Auto Loader
    │   └── 01_query_fipe_bronze.sql            # Consultas SQL de inspeção e auditoria (Bronze)
    ├── silver/
    │   ├── 02_transform_fipe_silver.py         # Limpeza, tipagem e deduplicação
    │   └── 02_query_fipe_silver.sql            # Consultas SQL de qualidade e validação (Silver)
    └── gold/
        ├── 03_transform_fipe_gold.py           # Consolidação analítica (preço atual)
        └── 04_query_fipe_gold.sql              # Consultas SQL analíticas (Gold)
```

### Unity Catalog (`workspace`)

```text
workspace (Catalog)
├── bronze (Schema)
│   ├── Volumes
│   │   └── fipe_files
│   │       ├── landing/                        # Arquivos JSON / NDJSON brutos da API
│   │       ├── schemas/bronze/                 # Schema inference do Auto Loader
│   │       └── checkpoints/bronze/             # Checkpoints de streaming do Auto Loader
│   ├── fipe_veiculos_config                    # Tabela Delta de controle de veículos ativos
│   └── fipe_preco                              # Tabela Delta bruta (histórico completo)
├── silver (Schema)
│   └── fipe_preco                              # Tabela Delta tratada e deduplicada por mês ref.
└── gold (Schema)
    └── fipe_preco_atual                        # Tabela Delta final com último preço por veículo
```

---

## Detalhamento das Camadas

### 1. Controle & Landing (`workspace.bronze.fipe_veiculos_config` e Volume `fipe_files`)

Responsável por parametrizar os veículos consultados e armazenar o payload bruto recebido da API.

- **Tabela de controle:** `workspace.bronze.fipe_veiculos_config` (Delta Managed)
  - Colunas: `vehicle_type` (`cars`, `motorcycles`, `trucks`), `brand_id`, `model_id`, `year_id`, `descricao`, `ativo`, `created_at`.
  - É inicializada automaticamente (apenas se estiver vazia) com 6 modelos de 6 marcas (Toyota, Fiat, VW, Honda, Hyundai e Chevrolet).
- **Resiliência na API pública (`fipe.api.br`):**
  - Respeita os limites da camada gratuita (500 req/dia e 50 req/min) com pausa entre chamadas, leitura dos headers `x-throttle-remaining` / `x-ratelimit-remaining` e retry com backoff exponencial em erros HTTP `429` e `5xx`.
- **Landing Zone (Volume):**
  - Cada execução grava um arquivo NDJSON (um objeto JSON por linha) em `/Volumes/workspace/bronze/fipe_files/landing/fipe_batch_<timestamp>.json`.

---

### 2. Camada Bronze (`workspace.bronze.fipe_preco`)

Armazena os dados **exatamente como vêm da fonte**, preservando histórico completo de todas as ingestões para rastreabilidade e reprocessamento.

- **Notebook:** `fipe_medallion/bronze/01_ingest_fipe_bronze.py`
- **Mecanismo de carga:** Spark Structured Streaming com **Auto Loader (`cloudFiles`)** em modo batch incremental (`trigger(availableNow=True)`), usando:
  - `cloudFiles.format = "json"`
  - `cloudFiles.inferColumnTypes = "true"`
  - `cloudFiles.schemaLocation = "/Volumes/workspace/bronze/fipe_files/schemas/bronze"`
  - `checkpointLocation = "/Volumes/workspace/bronze/fipe_files/checkpoints/bronze"`
- **Principais colunas:**
  - Originais da API: `vehicleType`, `codeFipe`, `brand`, `model`, `modelYear`, `fuel`, `fuelAcronym`, `price`, `referenceMonth`
  - Metadados técnicos: `_rescued_data`, `_ingested_at` (timestamp de ingestão), `_source_file` (caminho do arquivo no Volume)

---

### 3. Camada Silver (`workspace.silver.fipe_preco`)

Camada de dados **limpos, padronizados, tipados e deduplicados** por competência (`reference_month`), mantendo o histórico mensal de preços por veículo.

- **Notebook:** `fipe_medallion/silver/02_transform_fipe_silver.py`
- **Transformações aplicadas:**
  - Padronização de colunas para `snake_case`.
  - Conversão de tipos: `vehicle_type` (`INT`), `model_year` (`INT`), `price_brl` (`DECIMAL(18,2)` convertendo strings no formato `R$ 168.459,00` → `168459.00`).
  - **Deduplicação:** `row_number()` particionado por `(code_fipe, model_year, fuel_acronym, reference_month)` ordenado por `_ingested_at DESC`, mantendo apenas o registro mais recente de cada mês de referência.
- **Modo de escrita:** Delta `overwrite` com `overwriteSchema = true`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `vehicle_type` | `INT` | Tipo de veículo FIPE (ex.: `1` = carro) |
| `code_fipe` | `STRING` | Código oficial FIPE |
| `brand` | `STRING` | Marca do veículo |
| `model` | `STRING` | Modelo/versão do veículo |
| `model_year` | `INT` | Ano-modelo |
| `fuel` | `STRING` | Descrição do combustível |
| `fuel_acronym` | `STRING` | Sigla do combustível |
| `price_brl` | `DECIMAL(18,2)` | Valor FIPE em reais |
| `reference_month` | `STRING` | Mês de referência FIPE |
| `_ingested_at` | `TIMESTAMP` | Timestamp da ingestão selecionada |
| `_source_file` | `STRING` | Arquivo de origem na Landing |

---

### 4. Camada Gold (`workspace.gold.fipe_preco_atual`)

Camada de negócio pronta para consumo analítico (BI, dashboards AI/BI e consultas de negócio), exibindo o **preço mais recente de cada veículo**.

- **Notebook:** `fipe_medallion/gold/03_transform_fipe_gold.py`
- **Transformações aplicadas:**
  - Seleciona o registro mais recente por `(code_fipe, model_year, fuel_acronym)` ordenado por `_ingested_at DESC`.
  - Remove colunas técnicas de origem (`_source_file`, `vehicle_type`), renomeia `_ingested_at` para `updated_at` e ordena por `brand`, `model`, `model_year`.
- **Modo de escrita:** Delta `overwrite` com `overwriteSchema = true`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `code_fipe` | `STRING` | Código oficial FIPE |
| `brand` | `STRING` | Marca |
| `model` | `STRING` | Modelo/versão |
| `model_year` | `INT` | Ano-modelo |
| `fuel` | `STRING` | Combustível |
| `fuel_acronym` | `STRING` | Sigla do combustível |
| `price_brl` | `DECIMAL(18,2)` | Preço atual em reais |
| `reference_month` | `STRING` | Mês de referência |
| `updated_at` | `TIMESTAMP` | Data/hora da última atualização |

---

## Orquestração (Lakeflow Job via Databricks Asset Bundles — DABs)

O pipeline é empacotado e implantado de forma declarativa com **Databricks Asset Bundles (DABs)**, mantendo infraestrutura e código versionados juntos.

### Configuração do Bundle (`databricks.yml`)

- **Nome do bundle:** `fipe_medallion`
- **Inclusão de recursos:** `resources/*.yml`
- **Variável parametrizada:** `catalog` (default: `workspace`), repassada como parâmetro do job e lida nos notebooks via `dbutils.widgets.get("catalog")` (com fallback para `workspace`).

| Target | Modo | Perfil CLI | Caminho no Workspace | Catálogo (`var.catalog`) |
| --- | --- | --- | --- | --- |
| `dev` *(padrão)* | `development` | `DEFAULT` | `/Workspace/Users/jonatasmachado@gmail.com/.bundle/fipe_medallion/dev` | `workspace` |
| `prod` | `production` | `DEFAULT` | `/Workspace/Users/${workspace.current_user.userName}/.bundle/fipe_medallion/prod` | `workspace` |

### Definição do Job (`resources/fipe_medallion.job.yml`)

- **Resource key:** `fipe_medallion_job`
- **Nome implantado (`dev`):** `[dev jonatasmachado] [dev] FIPE Medallion Pipeline` (`job_id: 655666672916142`)
- **Compute:** Serverless (`performance_target: STANDARD` — adequado a pipeline ETL batch sem SLA estrito de latência)
- **Concorrência:** `max_concurrent_runs: 1`
- **Parâmetro de Job:** `catalog: ${var.catalog}`
- **Tags:** `aidevkit_project: ai-dev-kit`

| Ordem | `task_key` | Dependência (`depends_on`) | Condição (`run_if`) | Notebook (`source: WORKSPACE`) |
| ---: | --- | --- | --- | --- |
| 1 | `bronze_ingest` | — | — | `../fipe_medallion/bronze/01_ingest_fipe_bronze.py` |
| 2 | `silver_transform` | `bronze_ingest` | `ALL_SUCCESS` | `../fipe_medallion/silver/02_transform_fipe_silver.py` |
| 3 | `gold_transform` | `silver_transform` | `ALL_SUCCESS` | `../fipe_medallion/gold/03_transform_fipe_gold.py` |

### Comandos DABs (CLI)

```bash
# 1. Validar configuração em modo estrito (warnings viram erro)
databricks bundle validate --strict -t dev --profile DEFAULT

# 2. Implantar bundle (arquivos + job) no target dev
databricks bundle deploy -t dev --profile DEFAULT

# 3. Executar o job gerenciado pelo bundle
databricks bundle run fipe_medallion_job -t dev --profile DEFAULT

# 4. Consultar resumo e URLs dos recursos implantados
databricks bundle summary -t dev --profile DEFAULT

# 5. Exemplo: implantar/executar no target prod ou sobrescrever catálogo
databricks bundle deploy -t prod --profile DEFAULT
databricks bundle run fipe_medallion_job -t dev --var="catalog=workspace" --profile DEFAULT

# 6. Remover recursos implantados pelo bundle no target (destrutivo)
databricks bundle destroy -t dev --profile DEFAULT
```

> **Agendamento complementar no Workspace:** além do job gerenciado pelo bundle, existe o job agendado `FIPE Medallion Monthly Refresh` (`job_id: 102291060657538`), configurado para rodar todo dia 3 às 12h (`America/Sao_Paulo`) sobre os notebooks sincronizados em `/Users/jonatasmachado@gmail.com/fipe_medallion/`.

---

## Como Gerenciar os Veículos Monitorados

Para incluir ou desativar veículos sem modificar os notebooks, atualize a tabela de controle no Databricks SQL:

```sql
-- Consultar veículos configurados
SELECT * FROM workspace.bronze.fipe_veiculos_config;

-- Adicionar um novo veículo (vehicle_type: 'cars', 'motorcycles' ou 'trucks')
INSERT INTO workspace.bronze.fipe_veiculos_config
VALUES ('cars', '25', '7898', '2019-5', 'Honda HR-V Touring 2019', true, current_timestamp());

-- Desativar um veículo
UPDATE workspace.bronze.fipe_veiculos_config
SET ativo = false
WHERE brand_id = '23' AND model_id = '8124' AND year_id = '2019-5';
```

### Consulta na camada Gold

```sql
SELECT brand, model, model_year, fuel, price_brl, reference_month, updated_at
FROM workspace.gold.fipe_preco_atual
ORDER BY price_brl DESC;
```
