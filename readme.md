# Consumo de energia elétrica em Portugal (2021–2025)

**Projeto de grupo de Big Data — Parte I, 2026/2027.**

Solução para ingestão batch, curadoria e armazenamento do consumo mensal municipal da **E-REDES**, das observações meteorológicas do **Open-Meteo** e da população residente da **PORDATA**. Usa Python, SeaweedFS (S3), Parquet, Apache Spark, Apache Iceberg, Trino e MongoDB.

[Enquadramento](docs/enquadramento.md) · [Relatório](docs/relatorio/Relatorio.md) · [Resultados dos testes](src/tests/test_results.md) · [Evidências](docs/evidencias)

## Arquitetura e organização

- **RAW (`s3://raw/`)**: CSV da E-REDES, CSV da PORDATA e respostas JSON Open-Meteo acompanhadas de metadados e SHA-256.
- **CURATED (`s3://curated/`)**: ficheiros Parquet agregados/normalizados e relatórios de qualidade.
- **ANALYTICS (`s3://analytics/warehouse/`)**: tabelas Apache Iceberg escritas em Parquet, acessíveis pelo Spark e Trino.
- **MongoDB (`energia.open_meteo_raw`)**: JSON RAW do Open-Meteo, um documento por concelho/ano, com índices por chave, ano e coordenadas geoespaciais.

| Tabela Iceberg | Registos esperados no snapshot 2021–2025 |
|---|---:|
| `iceberg.e_redes.consumo_mensal_2021_2025` | 16 680 |
| `iceberg.open_meteo.clima_diario` | 507 628 |
| `iceberg.open_meteo.clima_mensal` | 16 680 |
| `iceberg.pordata.populacao_anual` | 1 390 |

A integração SQL das três fontes foi [verificada a 13/12/2026](docs/evidencias/evidencia_integracao_3_fontes.txt) com **16 680 linhas, zero linhas sem clima e zero sem população**. A criação de uma tabela materializada com indicadores de análise aprofundada fica para a Parte II.

## Preparação

Usar Docker Desktop com contentores Linux e Python 3. Executar os comandos na raiz do repositório em **cmd.exe**. Os scripts locais usam SeaweedFS em `http://localhost:8333` e MongoDB em `localhost:27017` com credenciais de laboratório.

**Preservar os volumes existentes.** Não executar `docker compose down -v`, remover volumes ou apagar `analytics/warehouse/`.

```cmd
docker ps -a --filter "name=energy-seaweedfs"
```

- Se o contentor estiver parado, executar `docker start energy-seaweedfs`. Se já estiver ativo, reutilizá-lo.
- Numa instalação nova, executar `docker compose -f src\docker-compose.yml up -d` e confirmar em `docker compose -f src\docker-compose.yml logs s3-init` a criação dos buckets `raw`, `curated` e `analytics`.

Identificar a rede do SeaweedFS e substituir o valor de exemplo no comando `set` pelo nome obtido. Se os projetos Compose existentes tiverem outros nomes, ajustar também os nomes dos projetos e contentores nos comandos seguintes.

```cmd
docker inspect energy-seaweedfs --format "{{json .NetworkSettings.Networks}}"
set SEAWEEDFS_NETWORK=bigdata-teste-20261210-224510_default
docker compose -p energia-analytics -f src\docker-compose-analytics.yml up -d
docker compose -p energia-analytics -f src\docker-compose-analytics.yml ps -a
```

## Verificar as tabelas existentes

```cmd
docker exec energia-analytics-trino-1 trino --execute "SHOW SCHEMAS FROM iceberg"
docker exec energia-analytics-trino-1 trino --execute "SELECT table_schema, table_name FROM iceberg.information_schema.tables WHERE table_schema IN ('e_redes','open_meteo','pordata')"
```

Se as quatro tabelas estiverem disponíveis, avançar para a [validação SQL](#validação-sql). Se faltarem tabelas, preparar apenas as fontes em falta. Se os Parquet CURATED já existirem, avançar para a [criação das tabelas](#criar-tabelas-iceberg).

## Ingestão e transformação

Instalar as dependências de cada fonte de preferência num ambiente virtual.

### E-REDES

Consultar o [guia de ingestão](docs/ingestao/e_redes/e_redes.md) antes de alterar os objetos originais.

```cmd
python -m pip install boto3 pyarrow
python src\ingest\e_redes\raw.py
python src\ingest\e_redes\curated.py
python src\tests\e_redes\validate_raw_curated_e_redes.py
python src\tests\e_redes\validate_curated_e_redes.py
```

### PORDATA

```cmd
python -m pip install -r src\lib\py-pordata.txt
python -m playwright install chromium
python src\ingest\pordata\pipeline.py
python src\tests\pordata\validate_pordata_curated.py
```

O script `pipeline.py` chama, por esta ordem, `download.py`, `convert.py`, `batch.py` e `transform.py`. Ver [guia PORDATA](docs/ingestao/pordata/pordata.md). O download pode mudar de comportamento se a página da PORDATA alterar os seletores ou o ficheiro publicado.

### Open-Meteo

Para uma recolha nova, seguir os guias de [centroides](docs/ingestao/open_meteo/01_centroides.md), [testes da API](docs/ingestao/open_meteo/02_testes_api.md) e [ingestão RAW](docs/ingestao/open_meteo/03_ingestao_open_meteo.md). O snapshot contém 1 390 pares de ficheiros JSON e metadados. Se os JSON RAW ainda não estiverem no armazenamento, consultar o [guia do snapshot](docs/ingestao/open_meteo/04_partilha_snapshot.md), que permite importar os dados já recolhidos sem repetir pedidos à API. Para converter JSON em Parquet CURATED:

```cmd
python -m pip install pandas pyarrow boto3
python src\transform\open_meteo_raw_to_curated.py --modo s3
```

Confirmar no [guia CURATED](docs/ingestao/open_meteo/05_curated.md) os cinco ficheiros Parquet (um por ano) e verificar `s3://curated/open_meteo/_qualidade/daily_relatorio.json`. A [execução de referência](docs/evidencias/evidencia_open_meteo_curated.txt) registou [zero problemas de qualidade](docs/evidencias/evidencia_open_meteo_qualidade.json).

## Criar tabelas Iceberg

Executar apenas os blocos correspondentes às tabelas em falta. O job PORDATA usa `.create()` e falha se a tabela já existir. O job Open-Meteo valida as tabelas existentes por omissão. A opção `--recriar` substitui-as.

**[E-REDES](docs/ingestao/e_redes/e_redes_iceberg_trino.md)**

```cmd
python src\analytics\download_e_redes_parquet.py
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/e_redes_to_iceberg.py
```

**PORDATA**

```cmd
python src\analytics\download_pordata_parquet.py
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/pordata_to_iceberg.py
```

**[Open-Meteo](docs/ingestao/open_meteo/07_iceberg_trino.md)**

```cmd
python src\analytics\download_open_meteo_parquet.py
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/open_meteo_to_iceberg.py
```

## Validação SQL

Os quatro scripts apenas leem dados no Trino. Os comandos guardam os resultados em `logs/validacao/` e substituem os resultados locais de execuções anteriores. Confirmar o código de saída zero após cada comando e comparar as contagens com a tabela inicial.

```cmd
if not exist logs\validacao mkdir logs\validacao
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_e_redes.sql > logs\validacao\e_redes.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_open_meteo.sql > logs\validacao\open_meteo.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_pordata.sql > logs\validacao\pordata.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_integracao_3_fontes.sql > logs\validacao\integracao_3_fontes.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
```

A validação da integração verifica as chaves e a cobertura anual. Para calcular o consumo anual por habitante, a população de cada concelho conta apenas uma vez por ano.

## MongoDB

O [guia MongoDB](docs/ingestao/open_meteo/06_mongodb.md) descreve a carga dos JSON RAW e as consultas geoespaciais. A [execução de referência](docs/evidencias/evidencia_mongodb.txt) incluiu 1 390 documentos.

```cmd
docker compose -p energia-nosql -f src\docker-compose-nosql.yml up -d
python -m pip install pymongo boto3
```

Executar `python src\nosql\open_meteo_to_mongodb.py` apenas para a carga inicial ou reconstrução. O importador substitui documentos com as mesmas chaves.

A demonstração **altera dados** ao criar, atualizar e remover uma anotação de teste e marcar o documento de Lisboa de 2024 como revisto.

```cmd
if not exist logs\validacao mkdir logs\validacao
python src\nosql\mongodb_demo.py > logs\validacao\mongodb.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
```

## Código e documentação

- [Ingestão](src/ingest) e [curadoria meteorológica](src/transform) das três fontes.
- [Dados de referência](src/data) e [dependências da PORDATA](src/lib/py-pordata.txt).
- [Jobs Spark](src/analytics/jobs) e [consultas de validação Trino](src/analytics/sql).
- [MongoDB](src/nosql) e [testes de qualidade](src/tests).
- [Fontes](docs/fontes) e [guias de ingestão](docs/ingestao) com metadados, limitações e instruções de execução.
- [Relatório e diagramas](docs/relatorio/Relatorio.md), [saídas de referência](docs/evidencias) e [capturas](docs/evidencias/imagens).

**Limitações:** ambiente de laboratório com instâncias singulares sem replicação de serviços, sem controlo de credenciais de produção; resultados analíticos descritivos, não causais. Não confundir testes locais com uma prova de replicação de dados ou tolerância a falhas.
