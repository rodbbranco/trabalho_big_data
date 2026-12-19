# Parte II — CP5 | Structured Streaming com persistência Gold em Iceberg

**Projeto:** Consumo de energia elétrica em Portugal (2021–2025)  
**Branch de desenvolvimento:** `20261218_V2`  
**Data dos testes:** 19/12/2026 (UTC)  
**Estado:** Implementação testada no ambiente local; produtor, Kafka, Structured Streaming, Iceberg e Trino validados.

## 1. Objetivo e âmbito

Construir um pipeline de eventos **sintéticos** de consumo elétrico municipal, separado dos dados oficiais das três fontes do projeto. Arquitetura:

`Python (confluent-kafka) → Redpanda/Kafka → Spark Structured Streaming → Iceberg em SeaweedFS S3 → Trino`.

O processamento usa **event time**, janelas **tumbling** de um minuto, **watermark** de dois minutos e escrita incremental com `foreachBatch` + `MERGE INTO`. O comando com `availableNow=True` processa os offsets disponíveis e termina; não constitui, por si só, um serviço permanentemente ativo.

A tabela de destino no Spark é `energia.analytics.consumo_streaming_janela_1m`, consultada no Trino como `iceberg.analytics.consumo_streaming_janela_1m`. Os dados da Parte I e a tabela Gold batch `consumo_clima_populacao_mensal` não foram substituídos.

## 2. Componentes e configuração verificados

| Componente | Configuração |
|---|---|
| Redpanda | `docker.redpanda.com/redpandadata/redpanda:v26.2.1`, container `energy-redpanda` |
| Tópico | `energia-consumo-eventos`; 3 partições; fator de replicação 1 |
| Kafka interno | `energy-redpanda:9092` |
| Kafka a partir do Windows | Porta `127.0.0.1:19092` |
| Spark | Apache Spark 3.5.5, Scala 2.12.18, Java 17 |
| Conector Kafka para Spark | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` via `spark-submit --packages` |
| Produtor Python | `confluent-kafka==2.16.2` |
| Rede Docker externa partilhada | `bigdata-teste-20261210-224510_default` |
| Checkpoint definitivo | `/opt/work/checkpoints/energia_gold_1m_v1` |
| Volume Docker persistente | `energia-analytics_streaming_checkpoints` montado **RW** em `/opt/work/checkpoints` |
| Pasta com jobs Spark | `/opt/work/jobs` montada **read-only**, deliberadamente |

**Organização dos ficheiros:** código-fonte por funcionalidade, sem `src/parte_II/`:

- `src/streaming/producer_energia.py`
- `src/streaming/requirements-producer.txt`
- `src/analytics/jobs/spark_kafka_smoke.py`
- `src/analytics/jobs/energia_streaming_janelas_smoke.py`
- `src/analytics/jobs/energia_streaming_gold.py`
- `src/docker-compose-streaming.yml`
- `src/docker-compose-analytics.yml` (adicionado o volume de checkpoints ao serviço Spark)
- `documentacao/parte_II/` (guias e evidências)

**Persistência e segurança:** não apagar os volumes Docker, o checkpoint ou os dados Iceberg para repetir testes. Não executar `docker compose down -v`. O volume de checkpoints pertence ao runtime e não deve ser versionado. A entrada `.gitignore` para a antiga localização na pasta de jobs pode permanecer como proteção adicional, mas o checkpoint operacional usa o volume `/opt/work/checkpoints`.

## 3. Esquema e semântica dos eventos

Cada mensagem Kafka contém `event_id`, `run_id`, `concelho_cod`, `concelho_nome`, `timestamp`, `consumo_kwh`, `origem` e `tipo_evento`. É publicada com a chave Kafka igual ao código do município; mensagens da mesma chave são enviadas para a mesma partição (na configuração observada).

São aceites apenas leituras com JSON e timestamp válidos, município de quatro dígitos, consumo numérico finito e não negativo, chave Kafka coerente, `origem="simulacao"` e `tipo_evento="leitura_consumo"`. **Os valores não são medições oficiais da E-REDES**, não devendo ser agregados aos consumos históricos reais.

**Reprodutibilidade do produtor:** o código utiliza por omissão `--seed 2026` na geração pseudoaleatória dos consumos. Por isso, dois comandos `--count 12` sem alteração da seed geram a mesma sequência de **valores de consumo**, mas com novos `event_id`, `run_id` e timestamps. Isto explica por que motivo o total da segunda série é idêntico ao da primeira. Não é evidência de duplicação indevida pelo Spark. Para uma sequência diferente, pode usar-se explicitamente outra seed (por exemplo, `--seed 2027`), registando-a no relatório.

## 4. Algoritmo de streaming e estratégia de escrita

1. `spark.readStream.format("kafka")` consome o tópico.
2. O payload JSON é analisado e validado; eventos inválidos são atualmente **filtrados** (ainda não existe quarentena de rejeitados).
3. `withWatermark("event_time", "2 minutes")` configura a tolerância a atraso em tempo de evento.
4. `window("event_time", "1 minute")` agrega por minuto e município.
5. Calculam-se `numero_eventos`, `consumo_total_kwh` e `consumo_medio_kwh`.
6. Em `outputMode("update")`, `foreachBatch` recebe linhas que podem representar valores ainda provisórios.
7. Um `MERGE INTO` usa `(janela_inicio_utc, concelho_cod)` como chave de negócio e **atribui os totais absolutos**, em vez de os somar a valores antigos.
8. Checkpoint persistente conserva offsets e estado entre execuções. A consulta final deve atualizar os metadados Iceberg na sessão principal antes de validar com `spark.table()`.

A abordagem reduz duplicação por reprocessamento e permite atualizar janelas ainda abertas. **Não equivale a uma garantia universal de exactly-once**, particularmente perante perda de checkpoint, duplicação de `event_id` na origem ou mutações de esquema. As janelas em modo `update` podem continuar abertas até o watermark avançar o suficiente.

## 5. Execuções e evidências reais

### 5.1. Produtor e leitura Kafka (primeiro lote)

- 12 mensagens solicitadas, 12 entregues, 0 falhadas, 0 pendentes.
- `run_id=20261219T000011Z-d3269800`.
- Distribuição observada: 4 eventos em cada uma das 3 partições.
- Spark Kafka smoke test: `records=12`, `invalid=0`, resultado `SUCCESS`.

Evidências: `03_produtor_20261218.txt`, `04_redpanda_consulta_20261219.txt`, `05_spark_kafka_smoke_20261219.txt`.

### 5.2. Janelas sem persistência

- Micro-batch 0: 12 eventos e 3 linhas agregadas; micro-batch 1: 0 linhas.
- Janela observada: `2026-12-19 00:00:00` a `00:01:00` (UTC).

| Município | Eventos | Total (kWh) | Média (kWh) |
|---|---:|---:|---:|
| Coimbra (`0603`) | 4 | 1085.979 | 271.495 |
| Lisboa (`1106`) | 4 | 1038.388 | 259.597 |
| Porto (`1312`) | 4 | 967.676 | 241.919 |

- Watermark final observado: `2026-12-18T23:58:13.726Z`, ainda anterior ao fecho da janela. Os valores eram provisórios no sentido do modo `update`.
- Resultado: `STRUCTURED STREAMING SMOKE: SUCCESS`.

Evidência: `06_structured_streaming_janelas_20261219.txt`.

### 5.3. Persistência Gold — primeira série

- Após correções, `batch_id=0`, `window_rows=3`, `STREAM GOLD UPSERT: ... SUCCESS`.
- Primeira leitura de validação Spark devolveu `rows=0`, mas a consulta **independente no Trino** confirmou que o commit Iceberg tinha sido efetuado:
  - 3 linhas; 3 municípios; 12 eventos; `3092.043` kWh.
- Após atualização dos metadados (`spark.catalog.refreshTable(args.table)`), nova execução do job terminou com código de saída `0` e `STREAM GOLD VALIDATION: rows=3 municipalities=3`.
- Uma reexecução sem novas mensagens conservou no Trino as **3 linhas, 12 eventos e 3092.043 kWh**, sem nova contabilização dos eventos.

Evidências: `07_streaming_gold_retry2_20261219.txt`, `09_streaming_gold_retry_20261219.txt`, `10_streaming_gold_trino_20261219.txt`.

### 5.4. Incremental — segundo lote (19/12/2026)

**Produtor:**

```text
SUMMARY requested=12 delivered=12 failed=0 pending=0 run_id=20261219T005703Z-7604f8a1
PRODUCER TEST: SUCCESS
```

**Spark:**

```text
STREAM GOLD MICRO-BATCH: batch_id=2 window_rows=3
STREAM GOLD UPSERT: batch_id=2 rows=3 SUCCESS
STREAM GOLD MICRO-BATCH: batch_id=3 window_rows=0
STREAM GOLD VALIDATION: rows=6 municipalities=3
STRUCTURED STREAMING GOLD: SUCCESS
```

**Trino:** `linhas=6`, `municipios=3`, `eventos=24`, `consumo_total_kwh=6184.086`.

A segunda execução consumiu 12 eventos adicionais e acrescentou três combinações município/janela, passando de 3 para 6 linhas e de 12 para 24 eventos. O total em kWh duplicou exatamente devido à seed padrão do gerador, conforme explicado acima.

Evidências: `11_produtor_incremental_20261219.txt`, `12_streaming_incremental_20261219.txt`. A consulta Trino final foi observada no terminal; recomenda-se guardar também a saída num ficheiro de evidência.

## 6. Problemas encontrados e correções

| Problema | Evidência | Correção | Resultado |
|---|---|---|---|
| Checkpoint em pasta de jobs só de leitura | `mkdir of file:/opt/work/jobs/.streaming_checkpoints/... failed` | Novo volume nomeado Docker `energia-analytics_streaming_checkpoints` montado RW em `/opt/work/checkpoints`; caminho do checkpoint atualizado | `CHECKPOINT_WRITABLE` |
| Vista temporária não visível na sessão do `MERGE` | `TABLE_OR_VIEW_NOT_FOUND energia_streaming_gold_updates` | Executar `MERGE` com `updates.sparkSession.sql(...)`, isto é, na mesma sessão que regista a vista | `STREAM GOLD UPSERT: ... SUCCESS` |
| Validação Spark mostrou zero após escrita Iceberg | Spark `rows=0`, Trino `rows=3` | Atualizar metadados com `spark.catalog.refreshTable(args.table)` antes da leitura da tabela | Spark `rows=3`, depois `rows=6` |
| Erro de indentação depois de editar código | `TabError: inconsistent use of tabs and spaces` | Uniformização de espaços e validação prévia com `ast.parse` | `PYTHON SYNTAX: OK` e job com código 0 |
| Tentativas de ligação IPv6 do produtor | `Connect to ipv6#[::1]:19092 failed` | Sem mudança obrigatória para o teste: todos os 12 eventos foram entregues via IPv4 | `delivered=12`, `failed=0`; melhorar `--broker 127.0.0.1:19092` em testes futuros |

As tentativas falhadas fazem parte do registo de desenvolvimento; não devem ser apresentadas no relatório como execuções bem-sucedidas.

## 7. Comandos de validação reproduzíveis (CMD, Windows)

### 7.1. Confirmar os montagens e permissão

```cmd
docker inspect energia-analytics-spark-iceberg-1 --format "{{range .Mounts}}{{println .Destination .RW .Name}}{{end}}"
docker exec energia-analytics-spark-iceberg-1 sh -lc "mkdir -p /opt/work/checkpoints/energia_gold_1m_v1 && test -w /opt/work/checkpoints/energia_gold_1m_v1 && echo CHECKPOINT_WRITABLE"
```

### 7.2. Executar processamento dos eventos atualmente disponíveis

```cmd
docker exec energia-analytics-spark-iceberg-1 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/work/jobs/energia_streaming_gold.py
```

### 7.3. Validar o Gold diretamente no Trino

```cmd
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) AS linhas, COUNT(DISTINCT concelho_cod) AS municipios, COALESCE(SUM(numero_eventos), 0) AS eventos, COALESCE(ROUND(SUM(consumo_total_kwh), 3), 0) AS consumo_total_kwh FROM iceberg.analytics.consumo_streaming_janela_1m"
```

**Nota:** `energia.analytics` é o nome usado pelo catálogo Spark, enquanto `iceberg.analytics` é o nome Trino para a mesma tabela.

## 8. Limitações e próximos passos

- Validar o estado final por município e por janela através de SQL, incluindo unicidade da chave `(janela_inicio_utc, concelho_cod)`.
- Guardar evidência SQL do estado após 24 eventos.
- Separar/quarentenar eventos inválidos e contabilizar entradas rejeitadas, se requerido para o conjunto de testes de qualidade.
- Criar consultas analíticas sobre Gold batch e streaming e o dashboard Superset.
- Executar benchmark do pipeline batch com volumes controlados, documentar tempos e recursos.
- Rever Docker Compose, variáveis de ambiente, README, política de retenção e privacidade, e preparar relatório final.

## 9. Declaração de apoio de IA

Foi utilizada assistência de IA para propor código PySpark/Python, configuração e documentação, bem como para diagnosticar os erros de checkpoint, sessão SQL, metadados e indentação. As contagens, códigos de saída, logs e resultados descritos nas secções de evidência foram fornecidos pelo grupo a partir das execuções no respetivo ambiente. A revisão crítica e a validação do trabalho permanecem da responsabilidade dos autores.
