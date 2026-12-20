-- Chart 3: national monthly electricity consumption and mean municipal temperature.
-- 60 observations (2021-2025), one per calendar month; not population-weighted climate.
-- Save as virtual dataset: viz_03_consumo_temperatura_mensal.
SELECT
    CAST(CONCAT(CAST(ano AS VARCHAR), '-', LPAD(CAST(mes AS VARCHAR), 2, '0'), '-01') AS DATE) AS data_mes,
    ano,
    mes,
    ROUND(SUM(CAST(consumo_kwh AS DOUBLE)) / 1000000000.0, 3) AS consumo_twh,
    ROUND(AVG(temp_media_c), 2) AS temperatura_media_c,
    ROUND(AVG(graus_dia_aquecimento), 2) AS graus_dia_aquecimento,
    ROUND(AVG(graus_dia_arrefecimento), 2) AS graus_dia_arrefecimento,
    COUNT(DISTINCT concelho_cod) AS municipios
FROM iceberg.analytics.consumo_clima_populacao_mensal
WHERE ano BETWEEN 2021 AND 2025
GROUP BY ano, mes
