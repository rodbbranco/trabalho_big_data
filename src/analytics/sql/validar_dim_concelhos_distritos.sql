-- Validate after creating the dimension: expected 278, 278, 18, 0, 0.
SELECT
    COUNT(*) AS registos,
    COUNT(DISTINCT concelho_cod) AS concelhos_unicos,
    COUNT(DISTINCT distrito) AS distritos,
    COUNT_IF(distrito IS NULL) AS sem_distrito,
    COUNT_IF(concelho_cod IS NULL OR LENGTH(concelho_cod) <> 4) AS codigos_invalidos
FROM iceberg.analytics.dim_concelhos_distritos;

-- All municipalities found in Gold must be present in the dimension: expected 0.
SELECT COUNT(*) AS concelhos_sem_referencia
FROM (
    SELECT DISTINCT concelho_cod
    FROM iceberg.analytics.consumo_clima_populacao_mensal
) AS g
LEFT JOIN iceberg.analytics.dim_concelhos_distritos AS d
    ON g.concelho_cod = d.concelho_cod
WHERE d.concelho_cod IS NULL;

-- One row per district, with readable district names.
SELECT codigo_distrito, distrito, COUNT(*) AS concelhos
FROM iceberg.analytics.dim_concelhos_distritos
GROUP BY codigo_distrito, distrito
ORDER BY codigo_distrito;
