# Runbook Operacional — Pipeline de Growth Olist (`olist_growth_daily_job`)

> **Dono:** Engenharia de BI & Growth  
> **SLA de atualização:** Diário até 08:00 BRT  
> **Escopo:** Diagnóstico e recuperação de falhas no Lakeflow Job `olist_growth_daily_job` e no Lakeflow Declarative Pipeline `olist_growth_pipeline`.

---

## 1. Arquitetura do DAG

```text
validate_landing_batch ──▶ run_lakeflow_pipeline ──▶ extra_dq_checks ──▶ refresh_growth_dashboard
```

| Tarefa | Tipo | Retries | Timeout | O que protege |
| :--- | :--- | :---: | :---: | :--- |
| `validate_landing_batch` | Python script | 1 | 300s | Presença dos CSVs das 7 entidades no Volume `landing` |
| `run_lakeflow_pipeline` | Lakeflow Pipeline | 1 | 900s | Ingestão Bronze + limpeza/Expectations Silver + Gold |
| `extra_dq_checks` | Python script | 0 | 300s | Unicidade da `fct_orders`, reconciliação de GMV e volume mínimo |
| `refresh_growth_dashboard` | AI/BI Dashboard | 1 | 300s | Atualização do painel `Olist Growth KPIs` |

---

## 2. Triagem Rápida (Primeiros 5 minutos)

1. **Identifique qual tarefa falhou** no e-mail de alerta ou em **Jobs & Pipelines → `olist_growth_daily_job` → Runs**.
2. **Comunique o status** ao canal de Growth se o SLA das 08:00 estiver em risco (*"Dashboard congelado com dados de D-1 devido a bloqueio de qualidade; investigação em andamento"*).
3. Siga o cenário correspondente na seção 3.

---

## 3. Cenários de Falha e Ação Corretiva

### Cenário A — Falha em `validate_landing_batch`
* **Sintoma:** `Falha na pré-checagem de ingestão: entidades sem CSV...`
* **Causa provável:** Atraso na entrega do arquivo pela origem ou falha de upload no Volume `/Volumes/workspace/olist_raw/landing/`.
* **Ação:**
  1. Verificar os arquivos no Volume via CLI:
     ```powershell
     databricks fs ls dbfs:/Volumes/workspace/olist_raw/landing/orders
     ```
  2. Acionar o time produtor (ou reexecutar a extração do dia).
  3. Reexecutar o Job a partir da tarefa `validate_landing_batch` (**Repair run**).

### Cenário B — Falha em `run_lakeflow_pipeline` por Expectation (`expect_or_fail`)
* **Sintoma:** Erro de violação de expectation na Silver — ex.: `price_not_null` em `slv_order_items` ou `valid_order_id` em `slv_orders`.
* **Causa provável:** **Schema drift** (coluna renomeada ou removida no CSV da origem) ou arquivo corrompido na landing zone.
* **Diagnóstico:**
  1. Abrir o run com falha do pipeline `olist_growth_pipeline` e clicar na tabela em vermelho.
  2. Inspecionar o schema ingerido na Bronze correspondente:
     ```sql
     DESCRIBE TABLE workspace.olist_bronze.brz_order_items;
     SELECT _source_file, COUNT(*) AS rows_with_null_price
     FROM workspace.olist_bronze.brz_order_items
     WHERE price IS NULL
     GROUP BY _source_file;
     ```
* **Ação Corretiva:**
  1. Substituir o arquivo corrompido no Volume `/Volumes/workspace/olist_raw/landing/<entidade>/ingestion_date=YYYY-MM-DD/` pelo lote corrigido pela origem.
  2. Como a Bronze é uma Streaming Table com Auto Loader que já ingeriu o arquivo quebrado, executar **Full refresh** na tabela Bronze afetada (ou no pipeline) para limpar os registros corrompidos.
  3. Rodar novamente o `olist_growth_daily_job` e validar que `extra_dq_checks` e `refresh_growth_dashboard` concluíram com sucesso.

### Cenário C — Falha em `extra_dq_checks`
* **Sintoma:** `DUPLICIDADE`, `RECONCILIAÇÃO GMV` ou `VOLUME BAIXO`.
* **Importante:** O dashboard **não foi atualizado** (protegido pelo *Circuit Breaker*). Não faça *retry* cego — investigue a causa raiz.
* **Diagnóstico:**
  * **Duplicidade:** checar chaves repetidas na `fct_orders` (`SELECT order_id, COUNT(*) FROM workspace.olist_gold.fct_orders GROUP BY order_id HAVING COUNT(*) > 1`).
  * **Reconciliação GMV:** rodar `pipeline/sql/01_validate_gold.sql` para identificar qual camada divergiu.
  * **Volume baixo:** confirmar com negócio se houve feriado/queda real de pedidos ou carga parcial na origem.

### Cenário D — Falha em `refresh_growth_dashboard`
* **Sintoma:** Timeout ou indisponibilidade do SQL Warehouse Serverless.
* **Ação:** Verificar se o SQL Warehouse está ativo e usar **Repair run** apenas na tarefa `refresh_growth_dashboard` (os dados Gold já estão íntegros).

---

## 4. Pós-Incidente
Para qualquer incidente que cause falha em produção ou atraso de SLA > 30 minutos:
1. Abrir um **Postmortem *blameless*** em `docs/incident_postmortem_XXX.md` em até 48h.
2. Registrar **ao menos uma ação preventiva** (ex.: nova validação na entrada, teste `pytest` ou alerta antecipado) com dono e prazo.
