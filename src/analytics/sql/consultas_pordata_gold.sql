-- CP7 | Portugal continental | Trino | Consultas independentes de leitura.
-- O consumo inclui atividades economicas e a populacao corresponde a residentes.

-- Q1. Como evoluiram consumo, populacao e consumo por habitante desde 2021?
-- Base 100 em 2021. O rácio continental usa os totais dos 278 concelhos.
WITH totais AS (
    SELECT ano, sum(populacao) AS residentes,
           sum(CAST(consumo_anual_kwh AS double)) AS kwh
    FROM iceberg.analytics.consumo_populacao_anual
    GROUP BY ano
), base AS (
    SELECT residentes, kwh FROM totais WHERE ano = 2021
)
SELECT t.ano,
       round(100e0 * t.residentes / b.residentes, 2) AS indice_populacao,
       round(100e0 * t.kwh / b.kwh, 2) AS indice_consumo,
       round(100e0 * (t.kwh / t.residentes) / (b.kwh / b.residentes), 2) AS indice_per_capita
FROM totais t CROSS JOIN base b
ORDER BY t.ano;

-- Q2. Que concelhos perderam residentes e aumentaram o consumo entre 2021 e 2025?
-- Comparar os extremos do periodo, sem somar taxas homologas arredondadas.
WITH evolucao AS (
    SELECT a.concelho_cod, p.concelho_nome,
           100e0 * (b.populacao - a.populacao) / a.populacao AS var_pop,
           100e0 * (b.consumo_anual_kwh - a.consumo_anual_kwh)
               / nullif(a.consumo_anual_kwh, 0) AS var_consumo
    FROM iceberg.analytics.consumo_populacao_anual a
    JOIN iceberg.analytics.consumo_populacao_anual b
      ON a.concelho_cod = b.concelho_cod AND b.ano = 2025
    JOIN iceberg.pordata.populacao_anual p
      ON p.concelho_cod = b.concelho_cod AND p.ano = b.ano
    WHERE a.ano = 2021 AND b.populacao < a.populacao
      AND b.consumo_anual_kwh > a.consumo_anual_kwh
)
SELECT concelho_cod, concelho_nome, round(var_pop, 2) AS variacao_populacao_pct,
       round(var_consumo, 2) AS variacao_consumo_pct
FROM evolucao
ORDER BY var_consumo DESC NULLS LAST, concelho_cod;

-- Q3. Em 2025, como varia o consumo por habitante com a dimensao do concelho?
-- Quatro grupos de tamanho semelhante. Cada concelho tem o mesmo peso na mediana.
WITH grupos AS (
    SELECT ntile(4) OVER (ORDER BY populacao, concelho_cod) AS grupo,
           populacao, kwh_por_habitante
    FROM iceberg.analytics.consumo_populacao_anual
    WHERE ano = 2025
), ordenados AS (
    SELECT grupo, count(*) AS concelhos, min(populacao) AS min_residentes,
           max(populacao) AS max_residentes,
           array_agg(kwh_por_habitante ORDER BY kwh_por_habitante) AS valores
    FROM grupos GROUP BY grupo
)
SELECT grupo, concelhos, min_residentes, max_residentes,
       round((valores[(concelhos + 1) / 2] + valores[(concelhos + 2) / 2]) / 2, 2)
           AS mediana_kwh_por_habitante
FROM ordenados ORDER BY grupo;
