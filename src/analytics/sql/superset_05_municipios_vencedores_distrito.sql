WITH consumo_anual AS (
    SELECT
        c.ano,
        d.codigo_distrito,
        d.distrito,
        c.concelho_cod,
        d.concelho_nome AS municipio,
        SUM(c.consumo_kwh) AS consumo_anual_kwh
    FROM iceberg.analytics.consumo_clima_populacao_mensal c
    INNER JOIN iceberg.analytics.dim_concelhos_distritos d
        ON c.concelho_cod = d.concelho_cod
    WHERE c.ano BETWEEN 2021 AND 2025
    GROUP BY
        c.ano,
        d.codigo_distrito,
        d.distrito,
        c.concelho_cod,
        d.concelho_nome
),

ranking_municipios AS (
    SELECT
        ano,
        distrito,
        municipio,
        consumo_anual_kwh,
        ROW_NUMBER() OVER (
            PARTITION BY ano, codigo_distrito
            ORDER BY
                consumo_anual_kwh DESC,
                concelho_cod ASC
        ) AS posicao
    FROM consumo_anual
)

SELECT
    ano,
    distrito,
    municipio,
    CONCAT(distrito, ' - ', municipio) AS distrito_municipio,
    ROUND(consumo_anual_kwh / 1000.000, 2) AS consumo_anual_mwh
FROM ranking_municipios
WHERE posicao = 1
ORDER BY
    ano DESC,
    consumo_anual_mwh DESC