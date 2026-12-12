-- ============================================================================
-- BIG DATA | E-REDES (2021-2025) | APACHE ICEBERG + TRINO
-- Ficheiro: src/analytics/sql/validate_e_redes.sql
-- Apenas consultas READ-ONLY (sem INSERT/UPDATE/DELETE/CREATE).
-- Motor: Trino 484; catalogo REST: iceberg; esquema: e_redes.
-- Testes 01-06: EXECUTADOS e validados em 12-12-2026.
-- Testes 07-11: COMPLEMENTARES, nao executados na sessao documentada.
-- ============================================================================

-- [01] Descoberta da tabela — VALIDADO
SHOW TABLES FROM iceberg.e_redes;
-- Resultado: consumo_mensal_2021_2025

-- [02] Resumo geral e reconciliacao com Curated — VALIDADO
SELECT
    COUNT(*) AS registos,
    COUNT(DISTINCT concelho_cod) AS municipios,
    MIN(ano) AS primeiro_ano,
    MAX(ano) AS ultimo_ano,
    SUM(consumo_kwh) AS consumo_total_kwh
FROM iceberg.e_redes.consumo_mensal_2021_2025;
-- Resultado: 16680 | 278 | 2021 | 2025 | 227689752420.753

-- [03] Duplicados, nulos em campos essenciais, periodos invalidos e negativos — VALIDADO
SELECT
    COUNT(*) - COUNT(DISTINCT ROW(concelho_cod, ano, mes)) AS duplicados,
    COUNT_IF(concelho_cod IS NULL OR ano IS NULL OR mes IS NULL OR consumo_kwh IS NULL) AS linhas_com_nulos,
    COUNT_IF(ano NOT BETWEEN 2021 AND 2025 OR mes NOT BETWEEN 1 AND 12) AS periodos_invalidos,
    COUNT_IF(consumo_kwh < 0) AS consumos_negativos
FROM iceberg.e_redes.consumo_mensal_2021_2025;
-- Resultado: 0 | 0 | 0 | 0
-- Nota: os 305 consumos negativos individuais foram observados no RAW;
--       a tabela CURATED/ICEBERG e agregada por municipio/mes e nao apresenta negativos.

-- [04] Cobertura de 60 meses por municipio — VALIDADO
SELECT COUNT(*) AS municipios_com_cobertura_incompleta
FROM (
    SELECT concelho_cod
    FROM iceberg.e_redes.consumo_mensal_2021_2025
    GROUP BY concelho_cod
    HAVING COUNT(*) <> 60
        OR COUNT(DISTINCT ano * 100 + mes) <> 60
) AS cobertura;
-- Resultado: 0

-- [05] Serie anual — VALIDADO
SELECT
    ano,
    COUNT(*) AS registos,
    COUNT(DISTINCT concelho_cod) AS municipios,
    SUM(consumo_kwh) AS consumo_total_kwh
FROM iceberg.e_redes.consumo_mensal_2021_2025
GROUP BY ano
ORDER BY ano;
-- 2021 | 3336 | 278 | 44038494060.210
-- 2022 | 3336 | 278 | 44998601795.119
-- 2023 | 3336 | 278 | 45193550966.288
-- 2024 | 3336 | 278 | 45965869161.841
-- 2025 | 3336 | 278 | 47493236437.295
-- Total dos cinco anos: 227689752420.753 kWh

-- [06] Estrutura de tabela, formato, versao, localizacao e particionamento — VALIDADO
SHOW CREATE TABLE iceberg.e_redes.consumo_mensal_2021_2025;
-- Resultado: format=PARQUET; compression_codec=ZSTD; format_version=2;
-- location=s3://analytics/warehouse/e_redes/consumo_mensal_2021_2025;
-- partitioning=ARRAY['ano']; consumo_kwh decimal(20,3).

-- ==========================================================================
-- VERIFICACOES COMPLEMENTARES (propostas; ainda NAO executadas)
-- ==========================================================================

-- [07] Distribuicao mensal e identificacao de eventuais lacunas por mes.
SELECT
    ano,
    mes,
    COUNT(*) AS registos,
    COUNT(DISTINCT concelho_cod) AS municipios,
    SUM(consumo_kwh) AS consumo_total_kwh
FROM iceberg.e_redes.consumo_mensal_2021_2025
GROUP BY ano, mes
ORDER BY ano, mes;
-- Esperado: 60 linhas (2021-01 a 2025-12), cada uma com 278 registos.

-- [08] Consistencia dos nomes e codigos territoriais por municipio.
SELECT
    concelho_cod,
    COUNT(DISTINCT concelho_nome) AS nomes_concelho,
    COUNT(DISTINCT distrito_cod) AS codigos_distrito,
    COUNT(DISTINCT distrito_nome) AS nomes_distrito
FROM iceberg.e_redes.consumo_mensal_2021_2025
GROUP BY concelho_cod
HAVING COUNT(DISTINCT concelho_nome) <> 1
    OR COUNT(DISTINCT distrito_cod) <> 1
    OR COUNT(DISTINCT distrito_nome) <> 1;
-- Esperado: nenhuma linha. Mesmo resultado nao substitui validacao contra CAOP.

-- [09] Nulos adicionais e designacoes em branco.
SELECT
    COUNT_IF(distrito_cod IS NULL OR distrito_nome IS NULL
          OR concelho_nome IS NULL) AS territorios_nulos,
    COUNT_IF(TRIM(distrito_cod) = '' OR TRIM(distrito_nome) = ''
          OR TRIM(concelho_cod) = '' OR TRIM(concelho_nome) = '') AS designacoes_em_branco
FROM iceberg.e_redes.consumo_mensal_2021_2025;
-- Esperado: 0 | 0.

-- [10] Exploracao descritiva — municipios com maior consumo agregado.
SELECT
    concelho_cod,
    concelho_nome,
    SUM(consumo_kwh) AS total_kwh
FROM iceberg.e_redes.consumo_mensal_2021_2025
GROUP BY concelho_cod, concelho_nome
ORDER BY total_kwh DESC
LIMIT 10;
-- Sem resultado predefinido; analise exploratoria.

-- [11] Metadados Iceberg; confirmar acessibilidade da tabela de snapshots.
SELECT *
FROM iceberg.e_redes."consumo_mensal_2021_2025$snapshots"
ORDER BY committed_at DESC
LIMIT 10;
-- Opcional; os resultados dependem do numero de snapshots existentes.
