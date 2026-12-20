-- Read-only checks for Trino. Run after loading the monthly Gold table and district dimension.
-- 1. Expect five years, 3336 rows and unique keys, 278 municipalities, 18 districts,
--    no missing district, invalid month, missing climate value or invalid consumption.
WITH anos (ano) AS (VALUES (2021), (2022), (2023), (2024), (2025))
SELECT a.ano, COUNT(g.ano) AS linhas,
       COUNT(DISTINCT ROW(g.concelho_cod, g.mes)) FILTER (WHERE g.ano IS NOT NULL) AS chaves,
       COUNT(DISTINCT g.concelho_cod) AS municipios,
       COUNT(DISTINCT d.distrito) AS distritos,
       COUNT_IF(d.distrito IS NULL) AS sem_distrito,
       COUNT_IF(g.mes IS NULL OR g.mes NOT BETWEEN 1 AND 12) AS meses_invalidos,
       COUNT_IF(g.temp_media_c IS NULL OR g.graus_dia_aquecimento IS NULL
                OR g.graus_dia_arrefecimento IS NULL) AS clima_incompleto,
       COUNT_IF(g.consumo_kwh IS NULL OR g.consumo_kwh < 0) AS consumos_invalidos
FROM anos a
LEFT JOIN iceberg.analytics.consumo_clima_populacao_mensal g ON a.ano = g.ano
LEFT JOIN iceberg.analytics.dim_concelhos_distritos d ON d.concelho_cod = g.concelho_cod
GROUP BY a.ano ORDER BY a.ano;

-- 2. Expect zero rows. Detect incomplete or inconsistent annual groups before ranking.
SELECT ano, concelho_cod, COUNT(*) AS linhas, COUNT(DISTINCT mes) AS meses,
       COUNT(populacao) AS populacoes, COUNT(DISTINCT populacao) AS valores_populacao
FROM iceberg.analytics.consumo_clima_populacao_mensal
GROUP BY ano, concelho_cod
HAVING ano IS NULL OR ano NOT BETWEEN 2021 AND 2025
    OR concelho_cod IS NULL OR NOT regexp_like(concelho_cod, '^[0-9]{4}$')
    OR COUNT(*) <> 12 OR COUNT(DISTINCT mes) <> 12 OR MIN(mes) <> 1 OR MAX(mes) <> 12
    OR COUNT(populacao) <> 12 OR COUNT(DISTINCT populacao) <> 1 OR MIN(populacao) <= 0
    OR COUNT(concelho_nome) <> 12 OR COUNT(DISTINCT concelho_nome) <> 1
    OR COUNT(consumo_kwh) <> 12 OR MIN(consumo_kwh) < 0
ORDER BY ano, concelho_cod;

-- 3. Expect zero rows. Compare keys and labels against E-REDES, including extra keys.
WITH origem AS (
    SELECT DISTINCT concelho_cod, concelho_nome, distrito_cod, distrito_nome
    FROM iceberg.e_redes.consumo_mensal_2021_2025
)
SELECT e.concelho_cod AS origem, d.concelho_cod AS dimensao,
       e.distrito_nome AS nome_origem, d.distrito AS nome_dimensao
FROM origem e FULL JOIN iceberg.analytics.dim_concelhos_distritos d
    ON e.concelho_cod = d.concelho_cod
WHERE e.concelho_cod IS NULL OR d.concelho_cod IS NULL
   OR e.concelho_nome IS DISTINCT FROM d.concelho_nome
   OR e.distrito_cod IS DISTINCT FROM d.codigo_distrito
   OR e.distrito_nome IS DISTINCT FROM d.distrito;

-- 4. Expect zero rows. The streaming key is municipality and start of the minute.
SELECT janela_inicio_utc, concelho_cod, COUNT(*) AS linhas
FROM iceberg.analytics.consumo_streaming_janela_1m
GROUP BY janela_inicio_utc, concelho_cod
HAVING COUNT(*) > 1 OR janela_inicio_utc IS NULL OR concelho_cod IS NULL
    OR COUNT(numero_eventos) <> COUNT(*) OR MIN(numero_eventos) <= 0
    OR COUNT(consumo_total_kwh) <> COUNT(*) OR MIN(consumo_total_kwh) < 0;
