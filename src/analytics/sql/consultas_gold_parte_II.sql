-- Big Data, Part II: Gold analytics queries (Trino / Apache Iceberg)
-- Data sources: E-REDES, Open-Meteo, PORDATA, and separate synthetic Kafka events.
-- Execute each statement independently in Trino or Apache Superset SQL Lab.
-- The streaming measurements are synthetic and must not be mixed with official E-REDES data.

-- Q1: How did municipal electricity consumption evolve nationally from 2021 to 2025?
SELECT
    ano,
    COUNT(DISTINCT concelho_cod) AS municipios,
    ROUND(SUM(CAST(consumo_kwh AS DOUBLE)) / 1000000000.0, 3) AS consumo_twh
FROM iceberg.analytics.consumo_clima_populacao_mensal
GROUP BY ano
ORDER BY ano;

-- Q2: Which municipalities had the highest annual electricity consumption per inhabitant in 2025?
-- This is total recorded electricity consumption per resident, NOT average household usage.
SELECT
    concelho_cod,
    concelho_nome,
    COUNT(DISTINCT mes) AS meses,
    MAX(populacao) AS populacao_2025,
    ROUND(SUM(CAST(consumo_kwh AS DOUBLE)) / 1000000.0, 3) AS consumo_gwh,
    ROUND(
        SUM(CAST(consumo_kwh AS DOUBLE)) / NULLIF(MAX(populacao), 0),
        2
    ) AS kwh_por_habitante
FROM iceberg.analytics.consumo_clima_populacao_mensal
WHERE ano = 2025
GROUP BY concelho_cod, concelho_nome
HAVING COUNT(DISTINCT mes) = 12
   AND MAX(populacao) > 0
ORDER BY kwh_por_habitante DESC, concelho_cod
LIMIT 10;

-- Q3a: What seasonal pattern connects monthly electricity use and climatic indicators?
-- Each climate indicator is an unweighted mean of municipal observations.
-- Electricity consumption is the mean NATIONAL monthly sum over the five years (TWh).
SELECT
    mes,
    COUNT(*) AS observacoes,
    ROUND(AVG(temp_media_c), 2) AS temperatura_media_c,
    ROUND(AVG(graus_dia_aquecimento), 2) AS aquecimento_medio,
    ROUND(AVG(graus_dia_arrefecimento), 2) AS arrefecimento_medio,
    ROUND(SUM(CAST(consumo_kwh AS DOUBLE)) / 5000000000.0, 3) AS consumo_medio_mensal_twh
FROM iceberg.analytics.consumo_clima_populacao_mensal
WHERE ano BETWEEN 2021 AND 2025
GROUP BY mes
ORDER BY mes;

-- Q3b: Pearson correlation using 60 separate national monthly observations.
-- Correlation is descriptive and does not establish causality.
WITH mensal AS (
    SELECT
        ano,
        mes,
        COUNT(*) AS observacoes,
        AVG(temp_media_c) AS temperatura,
        AVG(graus_dia_aquecimento) AS aquecimento,
        AVG(graus_dia_arrefecimento) AS arrefecimento,
        SUM(CAST(consumo_kwh AS DOUBLE)) / 1000000000.0 AS consumo_twh
    FROM iceberg.analytics.consumo_clima_populacao_mensal
    WHERE ano BETWEEN 2021 AND 2025
    GROUP BY ano, mes
)
SELECT
    COUNT(*) AS meses,
    MIN(observacoes) AS minimo_observacoes,
    MAX(observacoes) AS maximo_observacoes,
    ROUND(CORR(consumo_twh, temperatura), 4) AS correlacao_temperatura,
    ROUND(CORR(consumo_twh, aquecimento), 4) AS correlacao_aquecimento,
    ROUND(CORR(consumo_twh, arrefecimento), 4) AS correlacao_arrefecimento
FROM mensal;

-- Q4: Inspect persisted SYNTHETIC event aggregates by municipality and time window.
SELECT
    janela_inicio_utc,
    janela_fim_utc,
    concelho_cod,
    concelho_nome,
    numero_eventos,
    ROUND(consumo_total_kwh, 3) AS consumo_total_kwh,
    ROUND(consumo_medio_kwh, 3) AS consumo_medio_kwh
FROM iceberg.analytics.consumo_streaming_janela_1m
ORDER BY janela_inicio_utc, concelho_cod;

-- Validation: Count synthetic events and check duplicate municipality/window keys.
SELECT
    COUNT(*) AS linhas,
    COUNT(DISTINCT concelho_cod) AS municipios,
    COALESCE(SUM(numero_eventos), 0) AS eventos,
    COALESCE(ROUND(SUM(consumo_total_kwh), 3), 0) AS consumo_total_kwh
FROM iceberg.analytics.consumo_streaming_janela_1m;

SELECT
    janela_inicio_utc,
    concelho_cod,
    COUNT(*) AS repeticoes
FROM iceberg.analytics.consumo_streaming_janela_1m
GROUP BY 1, 2
HAVING COUNT(*) > 1;
