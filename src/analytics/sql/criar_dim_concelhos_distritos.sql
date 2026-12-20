-- Part II | Geographic dimension of Portugal mainland municipalities.
-- Source: validated E-REDES/Open-Meteo/PORDATA monthly Gold table (278 municipalities).
-- District labels follow the Portuguese administrative district coding (01..18).
-- Safe to re-run: does not replace an existing Iceberg table.
CREATE TABLE IF NOT EXISTS iceberg.analytics.dim_concelhos_distritos
WITH (format = 'PARQUET')
AS
WITH municipalities AS (
    SELECT DISTINCT concelho_cod, concelho_nome
    FROM iceberg.analytics.consumo_clima_populacao_mensal
),
districts (codigo_distrito, distrito) AS (
    VALUES
        ('01', 'Aveiro'), ('02', 'Beja'), ('03', 'Braga'),
        ('04', 'Bragança'), ('05', 'Castelo Branco'), ('06', 'Coimbra'),
        ('07', 'Évora'), ('08', 'Faro'), ('09', 'Guarda'),
        ('10', 'Leiria'), ('11', 'Lisboa'), ('12', 'Portalegre'),
        ('13', 'Porto'), ('14', 'Santarém'), ('15', 'Setúbal'),
        ('16', 'Viana do Castelo'), ('17', 'Vila Real'), ('18', 'Viseu')
)
SELECT
    m.concelho_cod,
    m.concelho_nome,
    SUBSTR(m.concelho_cod, 1, 2) AS codigo_distrito,
    d.distrito
FROM municipalities m
LEFT JOIN districts d
    ON d.codigo_distrito = SUBSTR(m.concelho_cod, 1, 2);
