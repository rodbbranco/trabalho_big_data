-- Chart 6 | Highest electricity-consumption month by district/year.
-- Aggregate all municipalities in a district by calendar month before ranking.
-- Deterministic tie-break: earliest month.
-- Superset virtual dataset: viz_06_mes_pico_por_distrito_ano.
WITH district_month AS (
    SELECT
        g.ano,
        d.codigo_distrito,
        d.distrito,
        g.mes,
        SUM(CAST(g.consumo_kwh AS DOUBLE)) AS consumo_mes_kwh,
        COUNT(DISTINCT g.concelho_cod) AS municipios
    FROM iceberg.analytics.consumo_clima_populacao_mensal g
    JOIN iceberg.analytics.dim_concelhos_distritos d
        ON d.concelho_cod = g.concelho_cod
    WHERE g.ano BETWEEN 2021 AND 2025
    GROUP BY g.ano, d.codigo_distrito, d.distrito, g.mes
),
ranked AS (
    SELECT
        ano,
        distrito,
        mes,
        consumo_mes_kwh,
        municipios,
        ROW_NUMBER() OVER (
            PARTITION BY ano, codigo_distrito
            ORDER BY consumo_mes_kwh DESC, mes ASC
        ) AS posicao
    FROM district_month
),
peaks AS (
    SELECT
        ano,
        distrito,
        mes,
        ELEMENT_AT(ARRAY[
            'Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho',
            'Julho', 'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro'
        ], mes) AS mes_nome,
        municipios,
        ROUND(consumo_mes_kwh / 1000000.0, 3) AS consumo_gwh
    FROM ranked
    WHERE posicao = 1
)
SELECT
    ano,
    distrito,
    mes,
    mes_nome,
    CONCAT(distrito, ' — ', mes_nome) AS rotulo_distrito_mes,
    municipios,
    consumo_gwh
FROM peaks
