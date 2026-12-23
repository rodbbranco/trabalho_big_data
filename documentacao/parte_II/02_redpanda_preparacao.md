# 02 — Etapa Streaming 1: Redpanda

## Objetivo

Instalar **um único broker Redpanda** na rede Docker já utilizada por SeaweedFS, Spark e Trino. O serviço de eventos é adicional; os containers e volumes da Parte I não são recriados.

## Base verificada

- Branch Git: `20261218_V2` (limpa e sincronizada no momento da verificação).
- Rede existente: `bigdata-teste-20261210-224510_default`.
- Spark atual: `tabulario/spark-iceberg:3.5.5_1.8.1`.
- Não há JARs Kafka em `/opt/spark/jars` (verificação por `ls .../*kafka*`).

## Passo 1 — Identificar a rede do laboratório

Na raiz do repositório, identificar a rede partilhada pelo Spark e pelo Trino. O nome acima corresponde ao ambiente de referência.

```cmd
docker inspect energia-analytics-spark-iceberg-1 energia-analytics-trino-1 --format "{{.Name}} {{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}"
```

## Passo 2 — Conferir a configuração

Introduzir o nome da rede comum no CMD e manter a janela aberta até concluir o arranque.

```cmd
set "SEAWEEDFS_NETWORK="
set /p "SEAWEEDFS_NETWORK=Rede Docker partilhada: "
docker network inspect "%SEAWEEDFS_NETWORK%" --format "{{.Name}}"
docker compose -p energia-streaming -f src\docker-compose-streaming.yml config --quiet
```

Avançar apenas se a rede estiver correta e ambos os comandos terminarem com sucesso.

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

## Passo 5 — Verificar o tópico

```cmd
docker exec energy-redpanda rpk topic list -X brokers=localhost:9092
```

Apenas se o tópico estiver ausente, criá-lo com três partições e uma réplica.

```cmd
docker exec energy-redpanda rpk topic create energia-consumo-eventos -p 3 -r 1 -X brokers=localhost:9092
```

Confirmar a configuração antes de seguir para o [produtor](03_produtor_eventos.md).

```cmd
docker exec energy-redpanda rpk topic describe energia-consumo-eventos -X brokers=localhost:9092
```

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
