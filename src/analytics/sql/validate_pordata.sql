-- ============================================================================
-- BIG DATA | PORDATA (2021-2025) | APACHE ICEBERG + TRINO
-- Ficheiro: src/analytics/sql/validate_pordata.sql
-- Apenas consultas READ-ONLY (sem INSERT/UPDATE/DELETE/CREATE).
-- Motor: Trino 484; catalogo REST: iceberg; esquema: pordata.
-- Testes 01-07: executados e validados em 12-12-2026.
-- Evidência: documentacao/relatorio/evidencia_pordata_trino.txt
-- ============================================================================

-- [01] Descoberta da tabela — VALIDADO
SHOW TABLES FROM iceberg.pordata;
-- Resultado: populacao_anual

-- [02] Contagem de registos por ano — VALIDADO
-- Esperado: 278 nas 5 rows
SELECT ano, count(*) AS registos
FROM iceberg.pordata.populacao_anual
GROUP BY ano
ORDER BY ano;

-- [03] Count de duplicados — VALIDADO
-- Esperado: 0
SELECT count(*) AS chaves_duplicadas
FROM (
    SELECT concelho_cod, ano
    FROM iceberg.pordata.populacao_anual
    GROUP BY concelho_cod, ano
    HAVING count(*) > 1
) AS duplicados;

-- [04] Verifica população inválida - VALIDADO
-- Esperado: 0
SELECT
    count(*) FILTER (
        WHERE concelho_cod IS NULL OR concelho_nome IS NULL
           OR ano IS NULL OR populacao IS NULL
    ) AS linhas_com_nulos,
    count(*) FILTER (WHERE populacao <= 0) AS populacoes_invalidas
FROM iceberg.pordata.populacao_anual;

-- [05] Cobertura completa por concelho.
-- Esperado: 0 concelhos com anos em falta e 278 concelhos no total.
WITH cobertura AS (
    SELECT concelho_cod, count(DISTINCT ano) AS anos
    FROM iceberg.pordata.populacao_anual
    WHERE ano BETWEEN 2021 AND 2025
    GROUP BY concelho_cod
)
SELECT
    count(*) FILTER (WHERE anos <> 5) AS concelhos_com_anos_em_falta,
    count(*) AS total_concelhos
FROM cobertura;

-- [06] Formato dos códigos de concelho.
-- Esperado: 0 códigos inválidos e pelo menos um com zero inicial.
SELECT
    count(*) FILTER (
        WHERE concelho_cod IS NULL
           OR NOT regexp_like(concelho_cod, '^[0-9]{4}$')
    ) AS codigos_invalidos,
    count(*) FILTER (WHERE concelho_cod LIKE '0%') AS codigos_com_zero_inicial
FROM iceberg.pordata.populacao_anual;

-- [07] Snapshot mais recente da tabela Iceberg.
-- Esperado: uma linha com a operação de escrita e 1390 registos no snapshot.
SELECT
    committed_at,
    snapshot_id,
    operation,
    summary['total-records'] AS total_registos
FROM iceberg.pordata."populacao_anual$snapshots"
ORDER BY committed_at DESC
LIMIT 1;