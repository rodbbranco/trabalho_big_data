# Consumo de energia elétrica em Portugal (2021–2025)

**Projeto de grupo de Big Data — Partes I e II, 2026/2027.**

**Âmbito geográfico: Portugal continental, 278 municípios e 18 distritos.**

Solução para ingestão batch, curadoria e armazenamento do consumo mensal municipal da **E-REDES**, das observações meteorológicas do **Open-Meteo** e da população residente da **PORDATA**. Usa Python, SeaweedFS (S3), Parquet, Apache Spark, Apache Iceberg, Trino e MongoDB.

[Percurso de execução e evidências](docs/transformacao.md) · [Enquadramento](docs/enquadramento.md) · [Relatório da Parte I](docs/relatorio/Relatorio.md) · [Resultados dos testes](src/tests/test_results.md) · [Evidências](docs/evidencias)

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

A integração SQL das três fontes foi [verificada a 13/12/2026](docs/evidencias/evidencia_integracao_3_fontes.txt) com **16 680 linhas, zero linhas sem clima e zero sem população**. A [Parte II](#parte-ii) acrescenta a Gold mensal, Redpanda, Structured Streaming, Superset e o ensaio de desempenho. Ver o [relatório integrado](docs/transformacao/14_relatorio_integrado.md) e a [auditoria](docs/transformacao/15_auditoria.md).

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
set "SEAWEEDFS_NETWORK="
set /p "SEAWEEDFS_NETWORK=Nome da rede apresentada pelo inspect: "
if not exist logs\validacao mkdir logs\validacao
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

No Windows usar Python 3.13 x64, Docker Desktop com Compose v2 e um ambiente virtual. Numa instalação nova, criar e ativar o ambiente na raiz.

~~~cmd
python -m venv .venv
call .venv\Scripts\activate.bat
python -m pip install -r src\lib\py-pordata.txt
python -m pip install requests pymongo -r src\streaming\requirements-producer.txt
~~~

Se as quatro tabelas já estiverem completas, avançar para a validação SQL. Os passos de recolha podem substituir objetos. As fontes públicas podem mudar. Os CSV históricos V1/V2 em src/data/e-redes têm cabeçalhos diferentes dos da API e incluem 2026. Não os fornecer diretamente a raw.py. Para conferir os dois ficheiros sem rede, usar `python src/tests/auditoria_entrega.py`.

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

**[PORDATA](docs/ingestao/pordata/pordata_iceberg_trino.md)**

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

O MongoDB é necessário para a demonstração NoSQL da Parte I. A Parte II lê Iceberg. Antes de criar qualquer serviço, verificar se já existe `energy-mongodb`. Se estiver parado, usar `docker start energy-mongodb` para preservar o volume. Configurar a conta existente em `src/nosql/.env` a partir do exemplo, ou definir MONGO_URI para os clientes. Uma alteração do ficheiro não redefine a conta guardada em MongoDB. Se a antiga palavra-passe de laboratório ainda estiver ativa, alterar a conta numa sessão autenticada e sincronizar o ficheiro local. Não eliminar o volume.

Apenas numa instalação **nova**, criar o ficheiro local com uma palavra-passe aleatória. O modo x recusa substituir um ficheiro existente.

~~~cmd
python -c "import secrets; open('src/nosql/.env','x',encoding='utf-8').write('MONGO_USER=admin\nMONGO_PASSWORD='+secrets.token_urlsafe(32)+'\n')"
~~~

O cliente aceita MONGO_URI, depois variáveis MONGO_USER e MONGO_PASSWORD e por fim o ficheiro local. Usar valores simples sem aspas nem espaços. Confirmar que não há variáveis antigas na sessão.

O [guia MongoDB](docs/ingestao/open_meteo/06_mongodb.md) descreve a carga dos JSON RAW e as consultas geoespaciais. A [execução de referência](docs/evidencias/evidencia_mongodb.txt) incluiu 1 390 documentos.

```cmd
REM Apenas em instalacao nova
docker compose --env-file src/nosql/.env -p energia-nosql -f src\docker-compose-nosql.yml up -d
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

## Parte II

Executar em CMD a partir da raiz com a rede SEAWEEDFS_NETWORK definida na mesma sessão. Confirmar que os prefixos dos contentores correspondem a `docker ps -a`. Interromper se um comando falhar. Se os serviços já existem, usar o respetivo projeto e volume. Estes comandos pressupõem a instalação de dependências descrita acima.

### 1. Gold e dimensão

~~~cmd
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/jobs/energia_gold.py
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\criar_dim_concelhos_distritos.sql
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\validar_dim_concelhos_distritos.sql
~~~

Esperam-se PART II BATCH GOLD: SUCCESS, 16 680 chaves mensais, 278 concelhos e 18 distritos. Se a Gold existente divergir, o job interrompe a escrita. Ver [batch](docs/transformacao/01_pipeline_batch.md) e [dimensão](docs/transformacao/09_dim_concelhos_distritos.md).

### 1.1. Evolução anual da população e do consumo

Com a Gold mensal validada, seguir o [guia anual](docs/transformacao/18_gold_anual_pordata.md). Confirmar a montagem de logs antes de executar. A dimensão distrital e o streaming são independentes deste cálculo.

~~~cmd
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/jobs/pordata_gold_anual.py
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\validate_pordata_gold.sql
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\consultas_pordata_gold.sql
~~~

Esperam-se 1 390 chaves concelho/ano, 278 concelhos por ano e zero nas colunas de erro. Interromper a sequência se uma verificação falhar.

### 2. Eventos sintéticos

~~~cmd
docker compose -p energia-streaming -f src\docker-compose-streaming.yml up -d
docker exec energy-redpanda rpk topic list -X brokers=localhost:9092
~~~

Aguardar disponibilidade do broker. Apenas se o tópico estiver ausente, executar

~~~cmd
docker exec energy-redpanda rpk topic create energia-consumo-eventos -p 3 -r 1 -X brokers=localhost:9092
~~~

Cada execução do produtor acrescenta eventos. Para uma consulta sem alterações, saltar diretamente para a etapa 3. A primeira execução Spark precisa de acesso ao conector Kafka. Preservar o checkpoint e a tabela em conjunto.

~~~cmd
python src\streaming\producer_energia.py --count 12 --interval 0.2
docker exec energia-analytics-spark-iceberg-1 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /opt/work/jobs/energia_streaming_gold.py
docker exec energia-analytics-trino-1 trino --execute "SELECT count(*), count(distinct concelho_cod), sum(numero_eventos) FROM iceberg.analytics.consumo_streaming_janela_1m"
~~~

O job availableNow termina depois de tratar os dados disponíveis. Comparar a soma de eventos antes e depois. A execução histórica acumulou 24 eventos de três municípios em seis linhas. O número de janelas depende dos instantes. Ver [fluxo e recuperação](docs/transformacao/06_structured_streaming_gold.md).

### 3. Exploração e validação

~~~cmd
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\consultas_gold_parte_II.sql
docker exec -i energia-analytics-trino-1 trino --output-format ALIGNED < src\analytics\sql\validar_dashboard_gold.sql
~~~

Comparar com [resultados](docs/transformacao/07_analytics_gold.md). A segunda sequência deve produzir 3 336 linhas por ano, 278 municípios e 18 distritos, sem erros, seguidos de três resultados vazios. Confirmar separadamente a presença de eventos.

### 4. Superset

Para uma instalação nova, gerar o ficheiro local uma vez e indicar nele a rede obtida na preparação. Não alterar chaves de uma instalação existente. Se o painel já existir, avançar para o teste do filtro.

~~~cmd
python src\superset\generate_env.py
notepad src\superset\.env
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml config --quiet
docker compose --env-file src\superset\.env -p energia-superset -f src\docker-compose-superset.yml up -d --build
docker exec energy-superset superset db upgrade
docker exec -it energy-superset superset fab create-admin
docker exec energy-superset superset init
~~~

Em http://127.0.0.1:8088 abrir Dashboards e importar primeiro [dashboard_historico.zip](src/analytics/superset/dashboard_historico.zip) e depois [dashboard_streaming.zip](src/analytics/superset/dashboard_streaming.zip), sem selecionar a substituição de objetos. O ZIP original de seis gráficos é uma referência de auditoria. Estes dois ZIPs reproduzem os seis gráficos de dezembro. Para a análise anual, importar também [dashboard_evolucao.zip](src/analytics/superset/dashboard_evolucao.zip) após validar a Gold anual. Ver [aceitação técnica](docs/transformacao/16_aceitacao_tecnica.md). Confirmar a ligação Trino descrita no [guia de instalação](docs/transformacao/08_superset_instalacao.md). Evitar substituir objetos existentes sem cópia. Alternar entre 2025 e 2021 e aplicar o filtro. Devem variar os gráficos 2, 5 e 6. Manter as duas séries históricas e a simulação independentes. Ver [importação](docs/transformacao/10_superset_importacao_validacao.md) e [métricas](docs/transformacao/11_dashboard_superset_6_graficos.md).

As exportações dos dois painéis foram guardadas em rascunho. Após importar, abrir cada painel e, se aparecer Draft, publicar pela interface do Superset quando for necessário disponibilizá-lo aos utilizadores autorizados. Confirmar Published e testar o acesso com a conta da demonstração. Na instalação do grupo, os dois já foram publicados. Ver [resultados e verificação de persistência](docs/transformacao/17_fecho_tecnico.md).

### 5. Desempenho e evidências

~~~cmd
src\analytics\benchmark_energia.cmd
python src\tests\auditoria_entrega.py
~~~

O primeiro comando cria um novo ficheiro de medições. O segundo confere os controlos históricos e os dois ensaios arquivados sem recorrer ao Docker. Ver [benchmark](docs/transformacao/12_benchmark_energia.md) e [qualidade, privacidade e rastreabilidade](docs/transformacao/13_qualidade_privacidade_rastreabilidade.md).
