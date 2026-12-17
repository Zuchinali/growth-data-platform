-- ============================================================================
-- Aula 1: Setup da estrutura no Unity Catalog (Databricks Free Edition)
-- Execute este script no SQL Editor do Databricks após criar sua conta.
-- ============================================================================

USE CATALOG workspace;

-- 1. Camada de aterrissagem (arquivos brutos via Volume)
CREATE SCHEMA IF NOT EXISTS olist_raw
COMMENT 'Camada de aterrissagem de arquivos brutos da Olist (simulação diária)';

CREATE VOLUME IF NOT EXISTS workspace.olist_raw.landing
COMMENT 'Volume gerenciado que recebe lotes diários de CSVs da Olist';

-- 2. Camada Bronze (ingestão incremental fiel à origem)
CREATE SCHEMA IF NOT EXISTS olist_bronze
COMMENT 'Camada Bronze: tabelas streaming com dados brutos ingeridos via Auto Loader';

-- 3. Camada Silver (dados limpos, tipados, deduplicados e validados por expectations)
CREATE SCHEMA IF NOT EXISTS olist_silver
COMMENT 'Camada Silver: entidades limpas e governadas com regras de qualidade';

-- 4. Camada Gold (modelo dimensional e KPIs de Growth para BI e Agente de IA)
CREATE SCHEMA IF NOT EXISTS olist_gold
COMMENT 'Camada Gold: Star Schema (fato/dimensões) e KPIs diários de Growth';

-- Verificação rápida
SHOW SCHEMAS IN workspace;
SHOW VOLUMES IN workspace.olist_raw;
