-- Trino | Gold anual PORDATA | 2021-2025 | Apenas leitura.
-- Confirmar as contagens indicadas e zero em todas as colunas de erros.

-- 01. Esperado: 1390 linhas, 1390 chaves, 278 concelhos, zero erros.
SELECT count(*) AS linhas,
       count(DISTINCT ROW(concelho_cod, ano)) AS chaves,
       count(DISTINCT concelho_cod) AS concelhos,
       count_if(concelho_cod IS NULL OR NOT regexp_like(concelho_cod, '^[0-9]{4}$')
                OR ano IS NULL OR ano NOT BETWEEN 2021 AND 2025
                OR populacao IS NULL OR populacao <= 0
                OR consumo_anual_kwh IS NULL OR consumo_anual_kwh < 0
                OR kwh_por_habitante IS NULL) AS erros_dados,
       count_if(nullif(trim(run_id), '') IS NULL OR data_processamento_utc IS NULL)
           AS erros_rastreabilidade
FROM iceberg.analytics.consumo_populacao_anual;

-- 02. Esperado: 278 concelhos por ano. Consumos e populacoes podem ser revistos.
SELECT ano, count(DISTINCT concelho_cod) AS concelhos,
       sum(populacao) AS residentes, sum(consumo_anual_kwh) AS consumo_kwh,
       round(sum(CAST(consumo_anual_kwh AS double)) / nullif(sum(populacao), 0), 2)
           AS kwh_por_habitante
FROM iceberg.analytics.consumo_populacao_anual
GROUP BY ano ORDER BY ano;

-- 03. Cada valor anual deve aparecer nos 12 meses da Gold mensal.
WITH mensal AS (
    SELECT concelho_cod, ano, count(*) AS linhas, count(DISTINCT mes) AS meses,
           min(mes) AS primeiro, max(mes) AS ultimo, count(populacao) AS preenchidos,
           min(populacao) AS pmin, max(populacao) AS pmax,
           sum(consumo_kwh) AS consumo, count(consumo_kwh) AS consumos
    FROM iceberg.analytics.consumo_clima_populacao_mensal
    GROUP BY concelho_cod, ano
)
SELECT count(*) AS pares_esperados_1390,
       count_if(m.concelho_cod IS NULL OR g.concelho_cod IS NULL) AS erros_chaves,
       count_if(linhas <> 12 OR meses <> 12 OR primeiro <> 1 OR ultimo <> 12
                OR preenchidos <> 12 OR consumos <> 12) AS erros_cobertura,
       count_if(pmin IS DISTINCT FROM g.populacao OR pmax IS DISTINCT FROM g.populacao)
           AS erros_populacao,
       count_if(consumo IS DISTINCT FROM g.consumo_anual_kwh) AS erros_consumo
FROM mensal m FULL JOIN iceberg.analytics.consumo_populacao_anual g
    ON m.concelho_cod = g.concelho_cod AND m.ano = g.ano;

-- 04. Recalcular a partir das duas fontes Iceberg, sem usar a Gold mensal.
-- A juncao com o ano anterior evita comparar anos separados por uma lacuna.
-- Arredondar apenas no fim. Em 2021 e com base zero, esperar NULL.
WITH energia AS (
    SELECT concelho_cod, ano, sum(consumo_kwh) AS kwh,
           count(*) = 12 AND count(consumo_kwh) = 12 AND count(DISTINCT mes) = 12
               AND min(mes) = 1 AND max(mes) = 12 AS completo
    FROM iceberg.e_redes.consumo_mensal_2021_2025
    GROUP BY concelho_cod, ano
), fonte AS (
    SELECT coalesce(e.concelho_cod, p.concelho_cod) AS cod,
           coalesce(e.ano, p.ano) AS ano, e.completo, e.kwh, p.populacao AS pop,
           CAST(e.kwh AS double) / nullif(p.populacao, 0) AS capita
    FROM energia e FULL JOIN iceberg.pordata.populacao_anual p
        ON e.concelho_cod = p.concelho_cod AND e.ano = p.ano
), esperado AS (
    SELECT f.*,
           round(100e0 * (f.pop - a.pop) / nullif(a.pop, 0), 2) AS var_pop,
           round(100e0 * (f.kwh - a.kwh) / nullif(a.kwh, 0), 2) AS var_kwh,
           round(100e0 * (f.capita - a.capita) / nullif(a.capita, 0), 2) AS var_capita
    FROM fonte f LEFT JOIN fonte a ON f.cod = a.cod AND f.ano = a.ano + 1
)
SELECT count(*) AS pares_esperados_1390,
       count_if(g.concelho_cod IS NULL OR f.cod IS NULL OR f.pop IS NULL
                OR f.completo IS DISTINCT FROM true) AS erros_cobertura,
       count_if(g.populacao IS DISTINCT FROM f.pop) AS erros_populacao,
       count_if(g.consumo_anual_kwh IS DISTINCT FROM f.kwh) AS erros_consumo,
       count_if(g.kwh_por_habitante IS DISTINCT FROM round(f.capita, 2)) AS erros_capita,
       count_if(g.variacao_populacao_pct IS DISTINCT FROM f.var_pop) AS erros_var_pop,
       count_if(g.variacao_consumo_pct IS DISTINCT FROM f.var_kwh) AS erros_var_consumo,
       count_if(g.variacao_per_capita_pct IS DISTINCT FROM f.var_capita) AS erros_var_capita
FROM esperado f FULL JOIN iceberg.analytics.consumo_populacao_anual g
    ON f.cod = g.concelho_cod AND f.ano = g.ano;
