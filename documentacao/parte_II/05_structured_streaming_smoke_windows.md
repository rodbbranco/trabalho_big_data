# Parte II — Atividade 4, etapa 1: Streaming por janela temporal (teste sem escrita)

**Estado:** código preparado; **ainda não executado** no ambiente Docker do grupo. Os resultados só devem ser assinalados como confirmados após inspeção do log real.

## Contexto validado anteriormente

- Branch Git `20261218_V2` publicada e sincronizada.
- Redpanda `v26.2.1`, broker `energy-redpanda:9092`, tópico `energia-consumo-eventos` com 3 partições.
- Produtor Python (`src/streaming/producer_energia.py`) enviou 12 mensagens sintéticas, zero falhas.
- Spark 3.5.5 / Scala 2.12.18, com conector `spark-sql-kafka-0-10_2.12:3.5.5` carregado via `--packages`.
- Teste de leitura Spark-Kafka já efetuado: 12 mensagens válidas, 4 em cada partição, `SPARK KAFKA SMOKE: SUCCESS`.

## Ficheiro novo

`src/analytics/jobs/energia_streaming_janelas_smoke.py`. O volume existente apresenta `src/analytics/jobs` ao container Spark em `/opt/work/jobs`; não é criada a pasta intermédia `src/parte_II`.

## Lógica da experiência

1. `spark.readStream.format("kafka")` subscreve o tópico, começando nos primeiros offsets **apenas na primeira execução deste checkpoint**.
2. O payload JSON tem esquema explícito, e o campo `timestamp` (UTC, com milissegundos e `Z`) é convertido para tempo de evento `event_time`.
3. O teste filtra as mensagens com campos obrigatórios inválidos, consumo negativo, origem diferente de `simulacao` ou chave Kafka inconsistente. **Este teste não inclui contabilização e quarentena de rejeitados**; isso será desenvolvido antes da versão persistida.
4. `withWatermark("event_time", "2 minutes")` define tolerância a eventos atrasados.
5. `window("event_time", "1 minute")` define uma janela **tumbling** de 1 minuto, agrupada por código/nome de município.
6. Calculam-se número de eventos, consumo total (kWh) e consumo médio (kWh) por município/janela.
7. O sink `foreachBatch` só **imprime** os agregados em modo `update`; não altera Iceberg, Kafka ou o SeaweedFS.
8. `trigger(availableNow=True)` processa até aos offsets disponíveis no arranque, terminando automaticamente. É uma execução delimitada para validar o código de streaming, não o serviço contínuo definitivo.

**Importante sobre watermark:** em modo `update`, as linhas são **provisórias** e podem ser atualizadas com mais eventos. O watermark controla a aceitação de atrasos/remoção de estado, mas os 12 eventos publicados em poucos segundos não demonstram por si só uma janela finalizada. Demonstrar os atrasos e o avanço do watermark com uma segunda execução experimental depois de validar a persistência.

## Checkpoint do teste

`/tmp/energia-streaming-checkpoints/janelas-smoke-v1`, dentro do container Spark. Esta localização é **temporária** e só serve para o teste de consola. Não apagar nem reutilizar o mesmo caminho para jobs definitivos. Na segunda execução com o mesmo checkpoint, os 12 eventos já processados **não devem reaparecer**. Não é preciso reiniciar o container. A versão de produção/laboratório persistido terá um checkpoint durável e separado.

## Comandos no CMD, na raiz do repositório

Depois de descarregar os ficheiros:

```cmd
copy "%USERPROFILE%\Downloads\energia_streaming_janelas_smoke.py" "src\analytics\jobs\energia_streaming_janelas_smoke.py"
copy "%USERPROFILE%\Downloads\05_structured_streaming_janelas_smoke.md" "documentacao\parte_II\05_structured_streaming_janelas_smoke.md"
docker exec energia-analytics-spark-iceberg-1 ls -l /opt/work/jobs/energia_streaming_janelas_smoke.py
```

Executar o job **uma vez**:

```cmd
docker exec energia-analytics-spark-iceberg-1 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/work/jobs/energia_streaming_janelas_smoke.py > documentacao\parte_II\evidencias\06_structured_streaming_janelas_20261219.txt 2>&1
echo Codigo Structured Streaming: %ERRORLEVEL%
findstr /C:"STREAM START:" /C:"STREAM MICRO-BATCH:" /C:"STREAM WINDOW:" /C:"STREAM PROGRESS:" /C:"STRUCTURED STREAMING SMOKE:" /C:"Traceback" /C:"Exception" documentacao\parte_II\evidencias\06_structured_streaming_janelas_20261219.txt
```

## Critérios de validação

- Código de saída `0` e linha `STRUCTURED STREAMING SMOKE: SUCCESS`.
- Pelo menos um `STREAM MICRO-BATCH` com `window_rows` positivo.
- Linhas `STREAM WINDOW` para os municípios representados nos 12 eventos (Lisboa, Porto, Coimbra), salvo se novas mensagens ou outro checkpoint mudarem o cenário.
- Registos `STREAM PROGRESS` com `input_rows` total igual ou superior a 12 na primeira execução.
- Consumos e médias positivos; origem dos eventos continua explicitamente sintética.
- Nenhuma modificação das tabelas Gold da Parte I/II.

## Diagnóstico

- `Failed to find data source: kafka`: verificar `--packages` e a cache Maven/Ivy.
- `StreamingQueryException`: pesquisar a causa no log integral (não apenas `findstr`).
- Falhas de interpretação temporal: confirmar padrão de timestamp `yyyy-MM-dd'T'HH:mm:ss.SSSX` face ao payload real.
- `window_rows=0` numa segunda execução: esperado caso não existam novas mensagens e o checkpoint já tenha registado os offsets.
- Estado do checkpoint: evitar apagar ficheiros ou volumes para repetir testes; documentar novas execuções e usar um caminho de checkpoint novo apenas se houver necessidade justificada.

## Próxima etapa

Converter este protótipo numa aplicação que persiste os agregados no **SeaweedFS** (Parquet/Iceberg), com checkpoint persistente, validação de rejeitados, idempotência e consulta independente no Trino. Não usar append simples para gravar atualizações de janelas sem discutir duplicações e possíveis reexecuções.

## Utilização de IA

Código e documentação criados com assistência de ChatGPT. O conteúdo é uma proposta técnica; não se afirmam testes Spark, contagens de saída ou resultados de execução até serem confirmados no ambiente real do grupo.
