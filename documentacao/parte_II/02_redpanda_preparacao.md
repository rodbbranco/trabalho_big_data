# Parte II — Etapa Streaming 1: Redpanda

## Objetivo
Instalar **um único broker Redpanda** na rede Docker já utilizada por SeaweedFS, Spark e Trino. O serviço de eventos é adicional; os containers e volumes da Parte I não são recriados.

## Base verificada
- Branch Git: `20261218_V2` (limpa e sincronizada no momento da verificação).
- Rede existente: `bigdata-teste-20261210-224510_default`.
- Spark atual: `tabulario/spark-iceberg:3.5.5_1.8.1`.
- Não há JARs Kafka em `/opt/spark/jars` (verificação por `ls .../*kafka*`).

## Passo 1 — Guardar o Compose
Copiar `docker-compose-streaming.yml` para a pasta `src/` do projeto. Evitar substituir `docker-compose-analytics.yml` e `docker-compose.yml`.

## Passo 2 — Conferir a configuração (apenas leitura)
```cmd
cd /d "C:\Users\kk31\Desktop\IPSantarém\MIA\BD\TP\Trabalho_BD"
set SEAWEEDFS_NETWORK=bigdata-teste-20261210-224510_default
docker compose -p energia-streaming -f src\docker-compose-streaming.yml config
```

## Passo 3 — Iniciar apenas Redpanda
```cmd
docker compose -p energia-streaming -f src\docker-compose-streaming.yml up -d
docker ps --filter "name=energy-redpanda"
```

## Passo 4 — Testar a API Kafka do broker
```cmd
docker exec energy-redpanda rpk cluster info -X brokers=localhost:9092
```

O broker deve mostrar informação do cluster, sem erros de ligação.

## Próxima etapa (não executar ainda)
Depois de o broker estar validado: criar um tópico para eventos **sintéticos de energia** e testar um produtor Python; configurar `spark-sql-kafka-0-10_2.12:3.5.5` (o conector Kafka Structured Streaming **não** está instalado na imagem atual), implementar janela e watermark e gravar Parquet/Iceberg no SeaweedFS com checkpoints persistentes.

## Segurança e limitações
- Desenvolvimento local; listener externo acessível apenas em `127.0.0.1:19092`.
- Listener interno `energy-redpanda:9092` para containers na rede Docker partilhada.
- Imagem fixada em `v26.2.1`; não utilizar `latest`.
- Este Compose não cria nem remove buckets, catálogos Iceberg ou volumes antigos.
- Não utilizar `docker compose down -v`, `docker volume prune` ou `docker system prune --volumes`.
- A documentação final deverá incluir `.env.example` e tratamento de credenciais para todos os serviços do projeto.

## Evidências a guardar
- `docker compose ... config` sem erros.
- `docker ps` com `energy-redpanda` em execução.
- `rpk cluster info` com informação do broker.
- `git status --short` antes do commit, para excluir logs/dados indevidos.

## Referências
- https://docs.redpanda.com/labs/docker-compose/single-broker/
- https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html
