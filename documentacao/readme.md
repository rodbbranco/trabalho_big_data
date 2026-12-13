# Consumo de energia elétrica em Portugal (2021–2025)

**Projeto de grupo de Big Data — Parte I, 2026/2027.**

Solução para ingestão batch, curadoria e armazenamento do consumo mensal municipal da **E-REDES**, das observações meteorológicas do **Open-Meteo** e da população residente da **PORDATA**. Usa Python, SeaweedFS (S3), Parquet, Apache Spark, Apache Iceberg, Trino e MongoDB.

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

A integração SQL das três fontes foi verificada a **13/12/2026**: **16 680 linhas, zero linhas sem clima e zero sem população**. A criação de uma tabela materializada com indicadores de análise aprofundada fica para a Parte II.

## Pré-requisitos

Docker Desktop (containers Linux), Python 3 e dependências Python das pipelines. Iniciar na raiz `Trabalho_BD`; os scripts Python locais utilizam, por omissão, S3 em `http://localhost:8333` e MongoDB em `localhost:27017` (credenciais de **laboratório**, não de produção). A instalação e os passos originais de ingestão são detalhados em [`documentacao/GUIA_DE_REPRODUCAO.md`](documentacao/GUIA_DE_REPRODUCAO.md).

**Importante:** se já existem volumes e containers no PC, reutilizá-los. Nunca executar `docker compose down -v`, `docker volume rm` ou operações que apaguem a zona `analytics/warehouse/`.

## Arranque seguro num PC com os volumes já criados

```cmd
docker start energy-seaweedfs
set SEAWEEDFS_NETWORK=bigdata-teste-20261210-224510_default
docker compose -p energia-analytics -f src\docker-compose-analytics.yml up -d
docker compose -p energia-nosql -f src\docker-compose-nosql.yml up -d
```

A rede indicada é específica do computador usado nos testes. Noutro PC, identificar a rede do SeaweedFS com `docker inspect energy-seaweedfs` e ajustar `SEAWEEDFS_NETWORK` antes do Compose analítico.

## Testes sem reingestão nem recriação de tabelas

```cmd
docker exec energia-analytics-trino-1 trino --execute "SHOW SCHEMAS FROM iceberg"
docker exec energia-analytics-trino-1 trino --execute "SHOW TABLES FROM iceberg.pordata"
docker exec energia-analytics-trino-1 trino --execute "SELECT COUNT(*) FROM iceberg.pordata.populacao_anual"
```

Executar as validações SQL e guardar os resultados e o código de saída:

```cmd
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_e_redes.sql > documentacao\relatorio\03_validacao_e_redes_20261213.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_open_meteo.sql > documentacao\relatorio\04_validacao_open_meteo_20261213.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_pordata.sql > documentacao\relatorio\05_validacao_pordata_20261213.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_integracao_3_fontes.sql > documentacao\relatorio\06_validacao_integracao_3_fontes_20261213.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
```

Os scripts acima são só de leitura. Não repetir os jobs Spark após as tabelas terem sido criadas sem confirmar previamente a existência e o comportamento do job `pordata_to_iceberg.py` (usa `.create()`).

## NoSQL: MongoDB

```cmd
python -m pip install pymongo boto3
python src\nosql\open_meteo_to_mongodb.py
python src\nosql\mongodb_demo.py > documentacao\relatorio\evidencia_mongodb.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
```

A demonstração NoSQL **efetua escritas controladas**: cria/atualiza/remove uma anotação de teste e marca o documento de Lisboa de 2024 como revisto. O importador deve ser executado apenas quando necessário para carga inicial ou reconstrução; numa segunda execução substitui documentos com as mesmas chaves.

## Código e documentação

- `src/ingest/`: pipelines batch das três fontes.
- `src/transform/`: RAW JSON Open-Meteo → Parquet CURATED.
- `src/analytics/`: descarga local de Parquet para Spark, jobs Iceberg e SQL Trino.
- `src/nosql/`: ingestão JSON → MongoDB e demonstração CRUD.
- `tests/`: testes de qualidade E-REDES e PORDATA.
- `documentacao/fontes/`, `documentacao/ingestao/`: origem, licenças, metadados, limitações, pipelines e decisões de armazenamento.
- `documentacao/relatorio/`: relatório e saídas reais de validação; não colocar mensagens pessoais nem capturas de conversas.

**Limitações:** ambiente de laboratório com instâncias singulares sem replicação de serviços, sem controlo de credenciais de produção; resultados analíticos descritivos, não causais. Não confundir testes locais com uma prova de replicação de dados ou tolerância a falhas.
