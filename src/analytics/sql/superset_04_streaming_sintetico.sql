-- Chart 4: synthetic Kafka/Structured Streaming observations only.
-- Not official E-REDES measurements. Save as virtual dataset: viz_04_streaming_municipios.
SELECT
    janela_inicio_utc,
    janela_fim_utc,
    concelho_nome AS municipio,
    numero_eventos,
    consumo_total_kwh,
    consumo_medio_kwh,
    atualizado_em_utc
FROM iceberg.analytics.consumo_streaming_janela_1m
