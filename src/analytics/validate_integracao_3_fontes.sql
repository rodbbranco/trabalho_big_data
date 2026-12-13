-- PARTE I | Integracao de tres fontes (apenas leitura) | Trino 484
-- Concelho_cod + ano + mes: E-REDES x clima mensal; concelho_cod + ano: populacao.
-- Executar com o Trino ligado e as tres tabelas Iceberg previamente carregadas.

-- [01] Cardinalidade, cobertura e unicidade da chave final.
SELECT COUNT(*) AS linhas,
       COUNT(DISTINCT ROW(e.concelho_cod, e.ano, e.mes)) AS chaves_unicas,
       COUNT_IF(m.concelho_cod IS NULL) AS sem_clima,
       COUNT_IF(p.concelho_cod IS NULL) AS sem_populacao
FROM iceberg.e_redes.consumo_mensal_2021_2025 e
LEFT JOIN iceberg.open_meteo.clima_mensal m
  ON e.concelho_cod = m.concelho_cod AND e.ano = m.ano AND e.mes = m.mes
LEFT JOIN iceberg.pordata.populacao_anual p
  ON e.concelho_cod = p.concelho_cod AND e.ano = p.ano;
-- Esperado: 16680, 16680, 0, 0.

-- [02] Cobertura por ano: 3336 municipios-mes por ano, sem falhas.
SELECT e.ano, COUNT(*) AS linhas,
       COUNT(DISTINCT e.concelho_cod) AS municipios,
       COUNT_IF(m.concelho_cod IS NULL) AS sem_clima,
       COUNT_IF(p.concelho_cod IS NULL) AS sem_populacao
FROM iceberg.e_redes.consumo_mensal_2021_2025 e
LEFT JOIN iceberg.open_meteo.clima_mensal m
  ON e.concelho_cod = m.concelho_cod AND e.ano = m.ano AND e.mes = m.mes
LEFT JOIN iceberg.pordata.populacao_anual p
  ON e.concelho_cod = p.concelho_cod AND e.ano = p.ano
GROUP BY e.ano ORDER BY e.ano;

-- [03] Aplicacao real do indicador: consumo anual por residente em Portugal continental.
-- A populacao e somada UMA vez por concelho e ano, nunca 12 vezes pelo join mensal.
WITH energia_ano AS (
  SELECT ano, SUM(CAST(consumo_kwh AS DOUBLE)) AS consumo_kwh
  FROM iceberg.e_redes.consumo_mensal_2021_2025
  GROUP BY ano
), residentes_ano AS (
  SELECT ano, SUM(CAST(populacao AS DOUBLE)) AS residentes
  FROM iceberg.pordata.populacao_anual
  GROUP BY ano
)
SELECT e.ano, ROUND(e.consumo_kwh / 1e9, 3) AS consumo_twh,
       CAST(p.residentes AS BIGINT) AS residentes,
       ROUND(e.consumo_kwh / NULLIF(p.residentes, 0), 2) AS consumo_anual_kwh_por_habitante
FROM energia_ano e JOIN residentes_ano p ON e.ano = p.ano
ORDER BY e.ano;

-- [04] Amostra das tres medidas integradas num concelho, para prova de leitura.
SELECT e.ano, e.mes, e.concelho_cod, e.concelho_nome,
       CAST(e.consumo_kwh AS DOUBLE) AS consumo_kwh,
       m.temp_media_c, p.populacao,
       ROUND(CAST(e.consumo_kwh AS DOUBLE) / NULLIF(CAST(p.populacao AS DOUBLE),0), 2)
         AS consumo_mensal_kwh_por_habitante
FROM iceberg.e_redes.consumo_mensal_2021_2025 e
JOIN iceberg.open_meteo.clima_mensal m
  ON e.concelho_cod = m.concelho_cod AND e.ano = m.ano AND e.mes = m.mes
JOIN iceberg.pordata.populacao_anual p
  ON e.concelho_cod = p.concelho_cod AND e.ano = p.ano
WHERE e.concelho_cod = '1106' AND e.ano = 2024
ORDER BY e.mes LIMIT 12;
