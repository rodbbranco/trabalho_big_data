# Parte II — Spark/Kafka: verificação de integração

**Estado:** validado no ambiente do grupo em 19/12/2026, com código de saída `0` e 12 eventos corretamente lidos.

## Contexto e objetivo

- Spark 3.5.5, Scala 2.12.18, Java 17.0.14.
- Redpanda `energy-redpanda` na rede Docker partilhada, acessível em `energy-redpanda:9092`.
- Tópico Kafka: `energia-consumo-eventos`, 3 partições, 1 réplica.
- Produtor Python testado anteriormente com 12 eventos sintéticos, 12 entregues e 0 falhas.
- Conector oficial Spark Structured Streaming/Kafka: `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5`.

## Script

`src/analytics/jobs/spark_kafka_smoke.py` — leitura *batch*, delimitada aos offsets atualmente disponíveis no Kafka, destinada apenas a validar a ligação.

O script:
1. Obtém uma sessão Spark.
2. Lê o tópico Kafka sem consumir/eliminar mensagens nem gravar resultados.
3. Analisa a carga útil JSON com um esquema explícito.
4. Verifica campos essenciais, consumo não negativo, origem simulada e correspondência entre chave Kafka e município.
5. Conta mensagens por partição e imprime uma amostra de cinco registos.
6. Falha caso existam menos de 12 mensagens (as publicadas anteriormente) ou alguma mensagem inválida.

## Comandos Windows CMD

Executar na raiz do repositório, após descarregar o script para Downloads:

```cmd
copy "%USERPROFILE%\Downloads\spark_kafka_smoke.py" "src\analytics\jobs\spark_kafka_smoke.py"

docker exec energia-analytics-spark-iceberg-1 ls -l /opt/work/jobs/spark_kafka_smoke.py

docker exec energia-analytics-spark-iceberg-1 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/work/jobs/spark_kafka_smoke.py > documentacao\parte_II\evidencias\05_spark_kafka_smoke_20261219.txt 2>&1

echo Codigo Spark Kafka: %ERRORLEVEL%

findstr /C:"KAFKA CONNECTOR:" /C:"KAFKA SNAPSHOT:" /C:"KAFKA PARTITION:" /C:"SPARK KAFKA SMOKE:" /C:"Exception" /C:"ERROR" documentacao\parte_II\evidencias\05_spark_kafka_smoke_20261219.txt
```

## Resultados esperados (confirmados na execução de 19/12/2026)

- **Confirmado:** código de saída `0`.
- **Confirmado:** `KAFKA CONNECTOR: OK`.
- **Confirmado:** `KAFKA SNAPSHOT: topic=energia-consumo-eventos records=12 invalid=0`.
- **Confirmado:** partição 0 = 4, partição 1 = 4, partição 2 = 4; total de 12 mensagens.
- **Confirmado:** `SPARK KAFKA SMOKE: SUCCESS`.

Se houver mais mensagens válidas no tópico, o total poderá ser superior a 12.

## Diagnóstico

- `Failed to find data source: kafka`: o conector não foi descarregado/resolvido corretamente.
- `unresolved dependency` ou `SSLHandshakeException`: falha de ligação ao repositório Maven/Ivy; verificar a parte inicial do log antes de instalar ficheiros manualmente.
- `TimeoutException`, `UnknownHostException`: verificar broker `energy-redpanda:9092` e rede Docker.
- Erro JSON: rever o contrato de eventos efetivamente publicado, sem substituir dados oficiais.

## Próxima fase

Após este smoke test, implementar leitura contínua com `readStream`, watermark de tempo de evento, agregação por janela e persistência num destino SeaweedFS com checkpoint dedicado. Separar explicitamente eventos sintéticos das fontes oficiais.

## Proveniência / assistência de IA

Script e orientações redigidos com assistência do ChatGPT; a execução, validação e interpretação devem ser confirmadas no ambiente do grupo antes da submissão.

## Registo cronológico — verificação real

- **Data:** 19/12/2026 (segundo os ficheiros de evidência e execução fornecida).
- **Script:** `src/analytics/jobs/spark_kafka_smoke.py`, visível no Spark como `/opt/work/jobs/spark_kafka_smoke.py` (3 540 bytes, confirmação `ls -l`).
- **Comando:** `docker exec energia-analytics-spark-iceberg-1 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/work/jobs/spark_kafka_smoke.py`.
- **Resultado:** exit code 0; conector funcional; 12 eventos sintéticos válidos; 0 inválidos; partições 0/1/2 com 4 eventos cada; `SPARK KAFKA SMOKE: SUCCESS`.
- **Evidência:** `documentacao/parte_II/evidencias/05_spark_kafka_smoke_20261219.txt`.
- **Limite deste teste:** foi uma **leitura batch** através de Spark; o `readStream`, watermark e janelas temporais ainda serão validados no próximo passo.
- **IA:** assistência ChatGPT na preparação do código e instruções; execução e contagens confirmadas pelo output apresentado pelo grupo.
