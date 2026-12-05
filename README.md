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
No Databricks Workspace, os notebooks ficam em `/Users/${workspace.current_user.userName}/fipe_medallion/`:

```text
Projeto Pleno/
├── .env.example                                # Template de variáveis de ambiente (sem segredos)
├── .gitignore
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

Os ambientes **`dev`** e **`prod`** são isolados por schemas (e opcionalmente por catálogo via `--var="catalog=..."`):

```text
workspace (Catalog)
├── dev_bronze / bronze (Schema)
│   ├── Volumes
│   │   └── fipe_files
│   │       ├── landing/                        # Arquivos JSON / NDJSON brutos da API
│   │       ├── schemas/bronze/                 # Schema inference do Auto Loader
│   │       └── checkpoints/bronze/             # Checkpoints de streaming do Auto Loader
│   ├── fipe_veiculos_config                    # Tabela Delta de controle de veículos ativos
│   ├── fipe_alertas_carga                      # Tabela Delta de auditoria e alertas de cargas especiais
│   └── fipe_preco                              # Tabela Delta bruta (histórico completo)
├── dev_silver / silver (Schema)
│   └── fipe_preco                              # Tabela Delta tratada, deduplicada e com reference_date
└── dev_gold / gold (Schema)
    └── fipe_preco_atual                        # Tabela Delta final priorizando mês de referência mais recente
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
  - Conversão ANSI-safe com `try_cast`: `vehicle_type` (`INT`), `model_year` (`INT`), `price_brl` (`DECIMAL(18,2)` convertendo `R$ 168.459,00` → `168459.00`).
  - **Parse do mês de referência:** converte `reference_month` em português (ex.: `dezembro de 2026`, `março de 2026`) para **`reference_date` (`DATE`, ex.: `2026-12-01`)**.
  - **Qualidade e alertas:** descarta registros inválidos (`code_fipe`, `model_year` ou `price_brl <= 0`) e registra alertas em `fipe_alertas_carga` caso haja descartes ou meses de referência não reconhecidos.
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
| `reference_date` | `DATE` | Data do 1º dia do mês de referência (`YYYY-MM-01`) |
| `_ingested_at` | `TIMESTAMP` | Timestamp da ingestão selecionada |
| `_source_file` | `STRING` | Arquivo de origem na Landing |

---

### 4. Camada Gold (`workspace.gold.fipe_preco_atual`)

Camada de negócio pronta para consumo analítico (BI, dashboards AI/BI e consultas de negócio), exibindo o **preço mais recente de cada veículo**.

- **Notebook:** `fipe_medallion/gold/03_transform_fipe_gold.py`
- **Transformações aplicadas:**
  - **Prioridade pelo mês de referência:** `row_number()` particionado por `(code_fipe, model_year, fuel_acronym)` ordenado por **`reference_date DESC NULLS LAST, _ingested_at DESC`** — garante que backfills de meses anteriores nunca sobrescrevam um mês de referência mais recente.
  - Remove colunas técnicas de origem (`_source_file`, `vehicle_type`), expõe `reference_date`, renomeia `_ingested_at` para `updated_at` e ordena por `brand`, `model`, `model_year`.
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
| `reference_date` | `DATE` | Data do mês de referência usada na priorização |
| `updated_at` | `TIMESTAMP` | Data/hora da última atualização |

---

## Orquestração (Lakeflow Job via Databricks Asset Bundles — DABs)

O pipeline é empacotado e implantado de forma declarativa com **Databricks Asset Bundles (DABs)**, mantendo infraestrutura e código versionados juntos.

### Configuração do Bundle (`databricks.yml`)

- **Nome do bundle:** `fipe_medallion`
- **Inclusão de recursos:** `resources/*.yml`
- **Variáveis parametrizadas:**
  - `catalog` (default: `workspace`) — catálogo Unity Catalog lido via `dbutils.widgets.get("catalog")` / `DATABRICKS_CATALOG`
  - `schema_bronze`, `schema_silver`, `schema_gold` — schemas isolados por ambiente (`dev_*` em `dev`, `bronze`/`silver`/`gold` em `prod`)
  - `volume_name` (default: `fipe_files`) — nome do Volume na camada Bronze
  - `api_base_url` (default: `https://fipe.api.br/api/v2`) — URL base da API FIPE
  - `load_type` (default: `regular`) — marcação de carga (`regular`, `backfill`, `especial`)
  - `fail_on_special_load` (`false` em `dev`, `true` em `prod`) — falha o job e dispara e-mail em carga parcial, limite diário da API ou `_rescued_data`
  - `alert_email` (default: `${workspace.current_user.userName}`) e `duration_warning_seconds` (default: `600`)
  - `fipe_secret_scope` / `fipe_secret_key` (opcionais) — Databricks Secret Scope/Key para `X-Subscription-Token`

| Target | Modo | Schemas | `fail_on_special_load` | Caminho no Workspace |
| --- | --- | --- | --- | --- |
| `dev` *(padrão)* | `development` | `dev_bronze`, `dev_silver`, `dev_gold` | `false` | `/Workspace/Users/${workspace.current_user.userName}/.bundle/${bundle.name}/dev` |
| `prod` | `production` | `bronze`, `silver`, `gold` | `true` | `/Workspace/Users/${workspace.current_user.userName}/.bundle/${bundle.name}/prod` |

### Definição do Job (`resources/fipe_medallion.job.yml`)

- **Resource key:** `fipe_medallion_job`
- **Nome implantado (`dev`):** `[dev ${workspace.current_user.short_name}] [dev] FIPE Medallion Pipeline`
- **Compute:** Serverless (`performance_target: STANDARD` — adequado a pipeline ETL batch sem SLA estrito de latência)
- **Concorrência & SLA:** `max_concurrent_runs: 1`, `queue.enabled: true`, `timeout_seconds: 1800`, `max_retries: 1` na Bronze
- **Monitoramento & Alertas:**
  - `health.rules`: alerta se duração exceder `${var.duration_warning_seconds}` (600s)
  - `email_notifications`: `on_failure` e `on_duration_warning_threshold_exceeded` para `${var.alert_email}`
  - **Tabela `fipe_alertas_carga`:** registra eventos `CARGA_ESPECIAL`, `CARGA_PARCIAL`, `LIMITE_DIARIO_API`, `RESCUED_DATA`, `REGISTROS_DESCARTADOS_SILVER` e `MES_REFERENCIA_INVALIDO`
- **Tags:** `aidevkit_project: ai-dev-kit`, `environment: ${bundle.target}`

| Ordem | `task_key` | Dependência (`depends_on`) | Condição (`run_if`) | Notebook (`source: WORKSPACE`) |
| ---: | --- | --- | --- | --- |
| 1 | `bronze_ingest` | — | — | `../fipe_medallion/bronze/01_ingest_fipe_bronze.py` |
| 2 | `silver_transform` | `bronze_ingest` | `ALL_SUCCESS` | `../fipe_medallion/silver/02_transform_fipe_silver.py` |
| 3 | `gold_transform` | `silver_transform` | `ALL_SUCCESS` | `../fipe_medallion/gold/03_transform_fipe_gold.py` |

### Comandos DABs (CLI)

```bash
# Defina o perfil via variável de ambiente (ou passe --profile <SEU_PROFILE>)
export DATABRICKS_CONFIG_PROFILE=<SEU_PROFILE>

# 1. Validar configuração em modo estrito (warnings viram erro)
databricks bundle validate --strict -t dev

# 2. Implantar bundle (arquivos + job) no target dev
databricks bundle deploy -t dev

# 3. Executar o job gerenciado pelo bundle
databricks bundle run fipe_medallion_job -t dev

# 4. Consultar resumo e URLs dos recursos implantados
databricks bundle summary -t dev

# 5. Exemplo: implantar/executar no target prod ou sobrescrever variáveis
databricks bundle deploy -t prod
databricks bundle run fipe_medallion_job -t dev --var="catalog=workspace"

# 6. Remover recursos implantados pelo bundle no target (destrutivo)
databricks bundle destroy -t dev
```

### Segurança, Variáveis de Ambiente e Secrets

- Nenhum e-mail pessoal, `job_id`, URL de workspace, token ou segredo é versionado no repositório.
- Utilize `.env.example` como modelo para variáveis locais (o arquivo `.env` e `.databrickscfg` estão protegidos no `.gitignore`).
- Para usar um token autenticado na API FIPE (`X-Subscription-Token`), armazene-o em um **Databricks Secret Scope** e passe `--var="fipe_secret_scope=<SCOPE>" --var="fipe_secret_key=<KEY>"` (ou defina `FIPE_API_TOKEN` via variável de ambiente).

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
