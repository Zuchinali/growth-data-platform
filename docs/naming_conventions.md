# Convenções de Nomenclatura e Governança — Plataforma de Dados Growth (Olist)

Este documento define o padrão de nomenclatura, modelagem e controle de acesso adotado no Unity Catalog (`workspace`) para garantir consistência entre pipelines (Projeto 1), Agente de IA (Projeto 2) e rituais de performance (Projeto 3).

---

## 1. Estrutura no Unity Catalog (3 Níveis)

```text
<catalog>.<schema>.<object>
```

| Schema | Camada | Prefixo de Tabela | Público com acesso `SELECT` | Propósito |
| :--- | :--- | :---: | :--- | :--- |
| `workspace.olist_raw` | Landing (Volume) | — (`landing/<entidade>/`) | Engenharia de Dados / Pipelines | Arquivos brutos imutáveis particionados por `ingestion_date=YYYY-MM-DD` |
| `workspace.olist_bronze` | Bronze | `brz_<entidade>` | Engenharia de Dados | Ingestão incremental via Auto Loader (`string`), com `_ingested_at` e `_source_file` |
| `workspace.olist_silver` | Silver | `slv_<entidade>` | Engenharia de Dados / Analytics Eng. | Dados limpos, tipados, deduplicados e protegidos por Expectations |
| `workspace.olist_gold` | Gold | `fct_*`, `dim_*`, `gld_*` | BI, Growth, Dashboards, Agente de IA | Star Schema e KPIs oficiais governados por Contratos de Dados |

---

## 2. Convenção de Tabelas na Camada Gold

* **`dim_<entidade_plural>`**: dimensões descritivas com grão único por entidade (ex.: `dim_customers`, `dim_sellers`).
* **`fct_<processo_plural>`**: tabelas fato no menor grão analítico do negócio (ex.: `fct_orders` no grão `order_id`).
* **`gld_<dominio>_<assunto>_<granularidade>`**: agregações oficiais de KPIs prontas para consumo executivo e por agentes de IA (ex.: `gld_growth_kpis_daily`).

---

## 3. Convenção de Colunas

* **Estilo:** `snake_case` em inglês, sem acentos ou abreviações ambíguas.
* **Chaves:** sempre terminadas em `_id` (`order_id`, `customer_unique_id`, `primary_seller_id`).
* **Valores monetários:** incluir a moeda no sufixo (`gmv_brl`, `freight_brl`, `avg_ticket_brl`, `total_payment_brl`).
* **Datas e timestamps:**
  * `DATE`: sufixo `_date` (`order_purchase_date`, `first_order_date`).
  * `TIMESTAMP`: sufixo `_timestamp` ou `_at` (`order_purchase_timestamp`, `_ingested_at`).
* **Flags booleanas:** prefixo `is_` (`is_delivered`, `is_delayed`).
* **Taxas e médias:** sufixo `_rate` (proporção decimal `0.0000`–`1.0000`, ex.: `delay_rate`) e prefixo `avg_` (`avg_ticket_brl`, `avg_review_score`).
* **Colunas técnicas de auditoria:** prefixo `_` (`_ingested_at`, `_source_file`), restritas a Bronze e Silver.

---

## 4. Regras de Qualidade e Evolução

* **Quebras de contrato na origem** (ex.: coluna obrigatória ausente ou chave nula) devem **falhar o pipeline** (`validate_landing_batch` + `@dp.expect_or_fail`), nunca zerar métricas silenciosamente.
* **Alterações breaking** em tabelas Gold (remover/renomear coluna ou mudar fórmula de KPI) exigem atualização do Data Contract em `docs/data_contracts/` e aviso prévio aos consumidores (Dashboards e Agente de IA).
