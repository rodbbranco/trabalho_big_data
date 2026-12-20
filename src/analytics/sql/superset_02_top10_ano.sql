WITH consumo_anual AS (
    SELECT
        ano,
        concelho_cod,
        concelho_nome AS municipio,
        COUNT(DISTINCT mes) AS meses,
        MAX(populacao) AS populacao,
        SUM(consumo_kwh) AS consumo_anual_kwh
    FROM iceberg.analytics.consumo_clima_populacao_mensal
    WHERE ano BETWEEN 2021 AND 2025
    GROUP BY
        ano,
        concelho_cod,
        concelho_nome
    HAVING COUNT(DISTINCT mes) = 12
        AND COUNT(consumo_kwh) = 12
        AND COUNT(DISTINCT populacao) = 1
        AND MAX(populacao) > 0
),

indicadores AS (
    SELECT
        ano,
        concelho_cod,
        municipio,
        meses,
        populacao,
        ROUND(
            consumo_anual_kwh / 1000000.000,
            3
        ) AS consumo_gwh,
        CAST(consumo_anual_kwh AS DOUBLE)
            / populacao AS consumo_por_habitante
    FROM consumo_anual
),

ranking AS (
    SELECT
        ano,
        municipio,
        meses,
        populacao,
        consumo_gwh,
        consumo_por_habitante,
        ROW_NUMBER() OVER (
            PARTITION BY ano
            ORDER BY
                consumo_por_habitante DESC,
                concelho_cod ASC
        ) AS posicao
    FROM indicadores
)

SELECT
    ano,
    posicao,
    municipio,
    meses,
    populacao,
    consumo_gwh,
    ROUND(consumo_por_habitante, 2) AS kwh_por_habitante
FROM ranking
WHERE posicao <= 10
ORDER BY
    ano DESC,
    posicao ASC