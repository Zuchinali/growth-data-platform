# Postmortem de Incidente #001 — Schema Drift em `order_items` (`price` → `item_price`)

| Campo | Detalhe |
| :--- | :--- |
| **Data do incidente** | 17/12/2026 |
| **Severidade** | SEV-2 (Falha de carga diária; sem corrupção de dados em produção) |
| **Componente afetado** | Lakeflow Job `olist_growth_pipeline` (`Job ID: 1124680238144186`) / tabela `workspace.olist_silver.slv_order_items` |
| **Runs de referência** | Falha inicial: `665224307790701` · Tentativa incremental: `571050901880202` · Full refresh: `7dde33e4-da84-498f-954a-f56c...` · Recuperação: `1036281655493050` |
| **Tempo de detecção** | Imediato (bloqueado automaticamente pela expectation `@dp.expect_or_fail("price_not_null")`) |
| **Tempo total de recuperação (MTTR)** | ~1h57 (09:44 → 11:41 BRT, incluindo diagnóstico, aprendizado sobre checkpoint do Auto Loader e reprocessamento) |
| **Autor** | Gustavo Zuchinali |

---

## 1. Resumo Executivo

Durante a ingestão do lote de **2018-01-14**, o arquivo `order_items_2018-01-14.csv` chegou na landing zone com uma quebra de contrato de schema (**coluna `price` renomeada para `item_price`**) e 10 registros duplicados (262 linhas no total vs. 252 válidas).

O Auto Loader ingeriu o arquivo na camada Bronze evoluindo o schema (`addNewColumns`), o que deixou `price = NULL` para todas as 262 linhas do lote. Na camada Silver, a expectation **`@dp.expect_or_fail("price_not_null", "price IS NOT NULL")`** interrompeu o pipeline imediatamente, bloqueando as tarefas `extra_dq_checks` e `refresh_growth_dashboard` (*Circuit Breaker*). **Nenhum dado corrompido chegou à camada Gold ou ao Dashboard de Growth.**

---

## 2. Impacto no Negócio

* **Integridade dos dados:** **100% preservada.** A camada Gold (`fct_orders` e `gld_growth_kpis_daily`) e o painel `Olist Growth KPIs` permaneceram exibindo os dados íntegros dos dias `2018-01-10` a `2018-01-13`.
* **SLA / Disponibilidade:** Atualização do lote `2018-01-14` atrasada em ~2 horas até a substituição do arquivo na origem e o `Full refresh` da Bronze.
* **Custo operacional:** 2 execuções falhas com retry (`665224307790701` e `571050901880202`) somando ~61 minutos de tentativas antes da correção definitiva.

---

## 3. Linha do Tempo (BRT)

* **09:43** — Lote `ingestion_date=2018-01-14` entregue no Volume `/Volumes/workspace/olist_raw/landing/order_items/` com coluna `price` renomeada para `item_price` e 10 linhas duplicadas.
* **09:44** — Job `olist_growth_pipeline` iniciado (`Run 665224307790701`). Tarefa `validate_landing_batch` aprovada em `14,6s` (verificava apenas existência do CSV, não o cabeçalho).
* **09:44–10:15** — Tarefa `run_lakeflow_batch` falhou em `slv_order_items` (`Expectations: 2 met | 1 unmet` — violação de `price_not_null`). Tarefas `extra_dq_checks` e `refresh_growth_dashboard` marcadas como `Skipped`.
* **10:53** — Diagnóstico via SQL Editor (`DESCRIBE TABLE workspace.olist_bronze.brz_order_items`) confirmou a presença de `item_price` no schema da Bronze e `price IS NULL` nas 262 linhas do arquivo `order_items_2018-01-14.csv`.
* **10:56** — Arquivo corrigido reenviado ao Volume (`batch_simulator.py --date 2018-01-14 --upload`) e Job reexecutado (`Run 571050901880202`). **A falha persistiu** porque o Job executa `Refresh all` (incremental) e o checkpoint do Auto Loader manteve as linhas corrompidas já gravadas na `brz_order_items`.
* **11:39** — Executado **`Run pipeline with full table refresh`** diretamente no pipeline `olist_growth_pipeline` (`Run 7dde33e4...`), resetando o checkpoint do Auto Loader e reprocessando todas as 18 tabelas com sucesso.
* **11:41** — Job `olist_growth_pipeline` disparado (`Run 1036281655493050`), concluindo o ciclo com o lote `2018-01-14` publicado na Gold e no Dashboard.

---

## 4. Causa Raiz (5 Porquês)

1. **Por que o Job falhou?** Porque a expectation `price_not_null` (`expect_or_fail`) falhou em `slv_order_items`.
2. **Por que `price` chegou nulo na Silver?** Porque o Auto Loader da Bronze (`schemaEvolutionMode = addNewColumns`) aceitou o CSV com `item_price` e preencheu `price = NULL`.
3. **Por que o arquivo com schema errado chegou até a Bronze?** Porque a Tarefa 1 (`validate_landing_batch.py`) validava apenas a **presença** de arquivos `.csv` no Volume, sem validar o **contrato de colunas obrigatórias**.
4. **Por que a primeira tentativa de recuperação (`Run 571050901880202`) ainda falhou após corrigir o CSV?** Porque o Lakeflow Job dispara um `Refresh all` incremental, que não sobrescreve registros já ingeridos pelo checkpoint do Auto Loader na Streaming Table Bronze.

---

## 5. O que Funcionou Bem

* A separação entre `expect_or_fail` (`price IS NOT NULL`) e `expect_or_drop` (`price > 0`) evitou o pior cenário possível: descartar um dia inteiro em silêncio e publicar **GMV = R\$ 0**.
* O padrão *Circuit Breaker* no DAG impediu a execução de `refresh_growth_dashboard`, protegendo os stakeholders de Growth.
* A coluna de auditoria `_source_file` na Bronze permitiu isolar em segundos exatamente qual lote causou a quebra.

---

## 6. Plano de Ação (Prevenção)

| # | Ação | Tipo | Status | Evidência |
| :-: | :--- | :--- | :---: | :--- |
| 1 | Adicionar validação de **colunas obrigatórias no cabeçalho dos CSVs** em `pipeline/jobs/validate_landing_batch.py` para barrar *schema drift* em ~15s antes da Bronze | Prevenção | **Concluído** | `pipeline/jobs/validate_landing_batch.py` (`REQUIRED_SCHEMAS`) |
| 2 | Documentar explicitamente no Runbook a diferença entre `Refresh all` (Job) e `Full table refresh` (Pipeline) para recuperação de Auto Loader | Operação | **Concluído** | `docs/runbook_pipeline_growth.md` |
| 3 | Publicar Contratos de Dados (YAML) das tabelas Gold e cobertura de testes unitários em `pytest` no CI | Governança | **Em andamento** | Aulas 7 e 9 |
