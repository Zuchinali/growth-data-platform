# Plataforma de Dados de Growth no Databricks (Olist)

> Projeto de portfólio ponta a ponta focado em **Engenharia de BI & Growth**, demonstrando ingestão incremental no **Databricks (Unity Catalog + Lakeflow Declarative Pipelines)**, qualidade de dados automatizada, orquestração com *Circuit Breaker*, resposta real a incidentes (*Postmortem* + *Runbook*), Contratos de Dados, Databricks Asset Bundles (IaC) e CI com `pytest`.

---

## Mapa do Monorepo

Este repositório foi estruturado para conectar três projetos complementares sobre o mesmo dataset público da **Olist** (~100 mil pedidos de e-commerce brasileiro):

| Pasta | Projeto | Status |
| :--- | :--- | :---: |
| [`pipeline/`](pipeline/) | **Projeto 1 — Pipeline de Growth no Databricks** (Medalhão, Expectations, Job DAG, Postmortem, DABs, CI) | Concluído |
| [`agent/`](agent/) | **Projeto 2 — Agente Analítico com Observabilidade** (Text-to-SQL sobre a Gold com dicionário de métricas e guardrails) | Planejado |
| [`performance/`](performance/) | **Projeto 3 — Ritual de Performance de Growth** (Árvore de métricas, deep dive de causa raiz e plano de ação) | Planejado |
| [`docs/`](docs/) | **Governança e Operação** (Convenções, Contratos de Dados Gold, Runbook e Postmortem) | Concluído |

---

## Arquitetura do Projeto 1

```mermaid
flowchart LR
    Kaggle["Olist CSVs (Kaggle)"] --> Sim["batch_simulator.py\n(lotes diários idempotentes)"]
    Sim -->|"databricks fs cp"| Vol[("Unity Catalog Volume\n/Volumes/workspace/olist_raw/landing/")]

    subgraph DAG["Lakeflow Job (olist_growth_daily_job)"]
        T1["1. validate_landing_batch\n(presença + contrato de schema)"]
        T2["2. Lakeflow Declarative Pipeline\nBronze (PySpark Auto Loader)\nSilver (PySpark + Expectations)\nGold (SQL Star Schema + KPIs)"]
        T3["3. extra_dq_checks\n(unicidade, reconciliação GMV,\nvolume mínimo · retries=0)"]
        T4["4. refresh_growth_dashboard\n(AI/BI Dashboard)"]
        T1 --> T2 --> T3 --> T4
    end

    Vol --> T1
```

### Decisões de Engenharia em Destaque

* **Unity Catalog Volumes (`olist_raw`):** substitui o legado DBFS, preservando arquivos brutos imutáveis particionados por `ingestion_date=YYYY-MM-DD` para auditoria e reprocessamento (*replay*).
* **Stack híbrida PySpark + SQL declarativo:**
  * **Bronze (`brz_*`):** Auto Loader (`cloudFiles`) incremental com `inferColumnTypes = false` e colunas de linhagem (`_ingested_at`, `_source_file`).
  * **Silver (`slv_*`):** funções puras PySpark em [`pipeline/src/transformations/`](pipeline/src/transformations/) (desacopladas do Databricks para 100% de cobertura em `pytest`) + Lakeflow Expectations diferenciadas por severidade:
    * `@dp.expect_or_fail`: `order_id IS NOT NULL`, `price IS NOT NULL` (barra quebras estruturais antes de zerar GMV);
    * `@dp.expect_or_drop`: `price > 0`, `freight_value >= 0`, `review_score BETWEEN 1 AND 5`;
    * `@dp.expect` (warn): `delivery_after_purchase`.
  * **Gold (`dim_customers`, `dim_sellers`, `fct_orders`, `gld_growth_kpis_daily`):** SQL declarativo com pré-agregação por CTE (`items_agg`, `payments_agg`) para eliminar *join fan-out* — validado no centavo via reconciliação automática (`Silver == fct_orders == gld_growth_kpis_daily`).
* **Orquestração com *Circuit Breaker*:** a tarefa `extra_dq_checks` roda **antes** do refresh do dashboard com `max_retries = 0` (falhas de qualidade são determinísticas e devem disparar alerta imediato).
* **Infrastructure as Code (DABs) + CI:** Pipeline e Job versionados em [`pipeline/databricks.yml`](pipeline/databricks.yml) e [`pipeline/resources/`](pipeline/resources/), validados com `databricks bundle validate -t dev`, com testes automatizados em [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Operação, Incidente Real e Governança

* **Incidente simulado e resolvido em produção (Free Edition):** injetamos *schema drift* (`price → item_price`) e duplicatas no lote `2018-01-14`. A expectation `price_not_null` bloqueou a carga antes da Gold, mantendo o Dashboard intacto. O diagnóstico, a lição de checkpoint do Auto Loader (`Refresh all` vs `Full table refresh`) e a trava preventiva implementada estão documentados em:
  * [Postmortem de Incidente #001](docs/incident_postmortem_001.md)
  * [Runbook Operacional do Pipeline](docs/runbook_pipeline_growth.md)
* **Padrões e Contratos de Dados:**
  * [Convenções de Nomenclatura e Governança](docs/naming_conventions.md)
  * [Contrato de Dados — `fct_orders`](docs/data_contracts/fct_orders.yml)
  * [Contrato de Dados — `gld_growth_kpis_daily`](docs/data_contracts/gld_growth_kpis_daily.yml)

---

## Como Reproduzir

### 1. Setup do Unity Catalog (Databricks Free Edition)
Execute [`pipeline/sql/00_setup_unity_catalog.sql`](pipeline/sql/00_setup_unity_catalog.sql) no SQL Editor do Databricks para criar os schemas (`olist_raw`, `olist_bronze`, `olist_silver`, `olist_gold`) e o Volume `landing`.

### 2. Simular chegada diária de lotes
Baixe os CSVs da Olist (Kaggle) em `data/raw/` e envie lotes diários ao Volume:
```powershell
python pipeline/scripts/batch_simulator.py --start-date 2018-01-10 --end-date 2018-01-14 --upload
```

### 3. Validar o Databricks Asset Bundle
```powershell
cd pipeline
databricks bundle validate -t dev
```

### 4. Rodar os testes automatizados localmente
```powershell
pip install -e ".[dev]"
pytest pipeline/tests -v
```
