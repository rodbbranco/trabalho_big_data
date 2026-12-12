-- ============================================================================
-- BIG DATA | OPEN-METEO (2021-2025) | APACHE ICEBERG + TRINO
-- Ficheiro: src/analytics/sql/validate_open_meteo.sql
-- Apenas consultas READ-ONLY (sem INSERT/UPDATE/DELETE/CREATE).
-- Motor: Trino 484; catálogo REST: iceberg; esquema: open_meteo.
-- Tabelas criadas por src/analytics/jobs/open_meteo_to_iceberg.py
-- ============================================================================

-- [01] Descoberta das tabelas
SHOW TABLES FROM iceberg.open_meteo;
-- Esperado: clima_diario, clima_mensal

-- [02] Resumo da tabela diária e reconciliação com a zona curated
SELECT
    COUNT(*) AS linhas,
    COUNT(DISTINCT concelho_cod) AS municipios,
    MIN(data) AS primeiro_dia,
    MAX(data) AS ultimo_dia,
    COUNT(DISTINCT data) AS dias_distintos
FROM iceberg.open_meteo.clima_diario;
-- Esperado: 507628 | 278 | 2021-01-01 | 2025-12-31 | 1826

-- [03] Qualidade: duplicados, nulos e coerência mínima <= média <= máxima
SELECT
    COUNT(*) - COUNT(DISTINCT ROW(concelho_cod, data)) AS duplicados,
    COUNT_IF(temperature_2m_mean IS NULL OR temperature_2m_max IS NULL OR temperature_2m_min IS NULL
             OR precipitation_sum IS NULL OR shortwave_radiation_sum IS NULL) AS linhas_com_nulos,
    COUNT_IF(temperature_2m_min > temperature_2m_mean OR temperature_2m_mean > temperature_2m_max) AS incoerencias
FROM iceberg.open_meteo.clima_diario;
-- Esperado: 0 | 0 | 0

-- [04] Cobertura: 365/366 dias por município e ano
SELECT ano, COUNT(*) AS linhas, COUNT(DISTINCT concelho_cod) AS municipios,
       MIN(dias) AS min_dias, MAX(dias) AS max_dias
FROM (SELECT concelho_cod, ano, COUNT(*) AS dias
      FROM iceberg.open_meteo.clima_diario GROUP BY concelho_cod, ano) AS t
GROUP BY ano ORDER BY ano;
-- Esperado: 278 municípios por ano; 365 dias (366 em 2024)

-- [05] Tabela mensal: 16 680 linhas, a mesma chave e o mesmo número de linhas da E-REDES
SELECT COUNT(*) AS linhas,
       COUNT(*) - COUNT(DISTINCT ROW(concelho_cod, ano, mes)) AS duplicados,
       SUM(n_dias) AS soma_dias,
       COUNT_IF(n_dias < 28) AS meses_incompletos
FROM iceberg.open_meteo.clima_mensal;
-- Esperado: 16680 | 0 | 507628 | 0

-- [06] Reconciliação diário -> mensal (precipitação total; diferença por arredondamento a 0,1 mm)
SELECT ROUND(d.total, 1) AS precipitacao_diario_mm,
       ROUND(m.total, 1) AS precipitacao_mensal_mm,
       ROUND(ABS(d.total - m.total), 1) AS diferenca_mm
FROM (SELECT SUM(precipitation_sum) AS total FROM iceberg.open_meteo.clima_diario) AS d
CROSS JOIN (SELECT SUM(precipitacao_total_mm) AS total FROM iceberg.open_meteo.clima_mensal) AS m;

-- [07] Clima anual em Portugal continental (média dos 278 municípios)
SELECT ano,
       ROUND(AVG(temp_media_c), 2) AS temp_media_c,
       ROUND(AVG(graus_dia_aquecimento) * 12, 0) AS graus_dia_aquecimento_ano,
       ROUND(AVG(graus_dia_arrefecimento) * 12, 0) AS graus_dia_arrefecimento_ano,
       ROUND(AVG(precipitacao_total_mm) * 12, 0) AS precipitacao_ano_mm
FROM iceberg.open_meteo.clima_mensal
GROUP BY ano ORDER BY ano;

-- [08] Integração com a E-REDES: correspondência das chaves concelho_cod + ano + mes
SELECT COUNT(*) AS linhas_e_redes,
       COUNT(m.concelho_cod) AS com_clima,
       COUNT(*) - COUNT(m.concelho_cod) AS sem_clima
FROM iceberg.e_redes.consumo_mensal_2021_2025 AS e
LEFT JOIN iceberg.open_meteo.clima_mensal AS m
  ON e.concelho_cod = m.concelho_cod AND e.ano = m.ano AND e.mes = m.mes;
-- Esperado: 16680 | 16680 | 0

-- [09] Exploração: consumo nacional mensal vs graus-dia (60 meses)
-- Correlação descritiva (não causal): o consumo sobe nos meses frios?
SELECT ROUND(CORR(consumo_gwh, gda), 3) AS corr_consumo_aquecimento,
       ROUND(CORR(consumo_gwh, gdr), 3) AS corr_consumo_arrefecimento
FROM (
    SELECT e.ano, e.mes,
           SUM(e.consumo_kwh) / 1e6 AS consumo_gwh,
           AVG(m.graus_dia_aquecimento) AS gda,
           AVG(m.graus_dia_arrefecimento) AS gdr
    FROM iceberg.e_redes.consumo_mensal_2021_2025 AS e
    JOIN iceberg.open_meteo.clima_mensal AS m
      ON e.concelho_cod = m.concelho_cod AND e.ano = m.ano AND e.mes = m.mes
    GROUP BY e.ano, e.mes
) AS nacional;

-- [10] Exploração: perfil sazonal (média 2021-2025 por mês do ano)
SELECT mes,
       ROUND(AVG(consumo_gwh), 1) AS consumo_medio_gwh,
       ROUND(AVG(temp), 1) AS temp_media_c,
       ROUND(AVG(gda), 0) AS graus_dia_aquecimento
FROM (
    SELECT e.ano, e.mes, SUM(e.consumo_kwh) / 1e6 AS consumo_gwh,
           AVG(m.temp_media_c) AS temp, AVG(m.graus_dia_aquecimento) AS gda
    FROM iceberg.e_redes.consumo_mensal_2021_2025 AS e
    JOIN iceberg.open_meteo.clima_mensal AS m
      ON e.concelho_cod = m.concelho_cod AND e.ano = m.ano AND e.mes = m.mes
    GROUP BY e.ano, e.mes
) AS t
GROUP BY mes ORDER BY mes;

-- [11] Snapshots Iceberg da tabela diária (metadados)
SELECT snapshot_id, committed_at, operation,
       summary['added-data-files'] AS ficheiros, summary['added-records'] AS registos
FROM iceberg.open_meteo."clima_diario$snapshots"
ORDER BY committed_at;
