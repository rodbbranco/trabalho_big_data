# Guia de reprodução do projeto Big Data — estado verificado em 13/12/2026

> Nota: este documento reúne os passos e encaminha para os guias específicos que contêm a lógica, os comandos e as validações. Não substitui os ficheiros `.py`, `.yml` ou `.sql` do repositório. As configurações e os nomes de projetos Docker dependem do ambiente de cada elemento.

## 1. Organização e estado verificado

| Componente | Guia detalhado | Estado demonstrado no material fornecido |
|---|---|---|
| E-REDES RAW/CURATED | [`ingestao/e_redes.md`](ingestao/e_redes.md) e [`e_redes_iceberg_trino.md`](e_redes_iceberg_trino.md) | Ingestão e reconciliação verificadas |
| PORDATA RAW/CURATED | [`ingestao/pordata.md`](ingestao/pordata.md) | Scripts e procedimentos detalhados; ver evidências disponíveis |
| Open-Meteo — centroides | [`ingestao/open_meteo/01_centroides.md`](ingestao/open_meteo/01_centroides.md) | CSV territorial no repositório |
| Open-Meteo — API | [`ingestao/open_meteo/02_testes_api.md`](ingestao/open_meteo/02_testes_api.md) | Testes documentados |
| Open-Meteo — RAW | [`ingestao/open_meteo/03_ingestao_open_meteo.md`](ingestao/open_meteo/03_ingestao_open_meteo.md) | Snapshot RAW com 1 390 pares JSON/meta disponível |
| Open-Meteo — partilha | [`ingestao/open_meteo/04_partilha_snapshot.md`](ingestao/open_meteo/04_partilha_snapshot.md) | Procedimento de exportação/importação e SHA-256 |
| Open-Meteo — CURATED | [`ingestao/open_meteo/05_curated.md`](ingestao/open_meteo/05_curated.md) | 5 Parquet, 507 628 linhas, 0 problemas de qualidade (`relatorio/evidencia_open_meteo_curated.txt`, `evidencia_open_meteo_qualidade.json`) |
| Spark → Iceberg → Trino | [`e_redes_iceberg_trino.md`](e_redes_iceberg_trino.md) | Tabela E-REDES e 11 testes Trino com sucesso |
| Open-Meteo — Iceberg/Trino | [`ingestao/open_meteo/07_iceberg_trino.md`](ingestao/open_meteo/07_iceberg_trino.md) | `clima_diario` (507 628) e `clima_mensal` (16 680); 11 testes Trino (`relatorio/04_validacao_open_meteo_trino.txt`) |
| Tabela integrada E-REDES + meteorologia + população | [`ingestao/open_meteo/07_iceberg_trino.md`](ingestao/open_meteo/07_iceberg_trino.md) (junção E-REDES × clima) | **Junção tripla validada no Trino em 13/12/2026**: 16 680 linhas, 0 sem clima e 0 sem população; a materialização persiste como trabalho futuro |
| NoSQL/MongoDB | [`ingestao/open_meteo/06_mongodb.md`](ingestao/open_meteo/06_mongodb.md) | 1 390 documentos; escrita, leitura, agregação, geoespacial e explain (`relatorio/evidencia_mongodb.txt`) |

## 2. Preparação comum

Com Docker Desktop ativo, entrar na raiz do repositório (`Trabalho_BD`). Instalar dependências conforme o pipeline, idealmente num ambiente virtual. O ponto S3 usado pelos scripts locais é `http://localhost:8333` (SeaweedFS), com buckets `raw`, `curated` e `analytics`.

Se o SeaweedFS já está a funcionar, **reutilizar o contentor e o volume existentes**, não iniciar outro projeto Compose com o mesmo `container_name`. Nunca executar `docker compose down -v` na infraestrutura do grupo.

```cmd
docker ps -a --filter "name=energy-seaweedfs"
docker inspect energy-seaweedfs --format "{{json .NetworkSettings.Networks}}"
```

## 3. E-REDES

Na raiz do repositório, com as dependências `boto3` e `pyarrow` instaladas, os scripts relevantes são:

```cmd
python src\ingest\e_redes\raw.py
python src\ingest\e_redes\curated.py
python tests\e_redes\validate_raw_curated_e_redes.py
python tests\e_redes\validate_curated_e_redes.py
```

Consultar [`e_redes_iceberg_trino.md`](e_redes_iceberg_trino.md) antes de executar, para evitar alterações desnecessárias aos objetos originais.

## 4. PORDATA

Na raiz do repositório, instalar as dependências pelo caminho **que existe efetivamente no arquivo**:

```cmd
python -m pip install -r src\lib\py-pordata.txt
python -m playwright install chromium
python src\ingest\pordata\pipeline.py
```

O script `pipeline.py` chama, por esta ordem, `download.py`, `convert.py`, `batch.py` e `transform.py`. Ver [guia PORDATA](ingestao/pordata.md). O download pode mudar de comportamento se a página da PORDATA alterar os seletores ou o ficheiro publicado.

## 5. Open-Meteo

Se os JSON RAW ainda não estiverem no armazenamento, consultar o [guia do snapshot](ingestao/open_meteo/04_partilha_snapshot.md), que permite importar os dados já recolhidos sem repetir pedidos à API. Para converter JSON em Parquet CURATED:

```cmd
python -m pip install pandas pyarrow boto3
python src\transform\open_meteo_raw_to_curated.py --modo s3
```

Verificar obrigatoriamente o relatório `s3://curated/open_meteo/_qualidade/daily_relatorio.json` e os cinco objetos Parquet por ano; consultar [guia CURATED](ingestao/open_meteo/05_curated.md).

## 6. Iceberg e Trino

O Compose analítico utiliza a rede externa da instância SeaweedFS já existente. Definir o nome da rede mostrado pelo `docker inspect` (o exemplo seguinte corresponde ao ambiente que foi testado):

```cmd
set SEAWEEDFS_NETWORK=bigdata-teste-20261210-224510_default
docker compose -p energia-analytics -f src\docker-compose-analytics.yml up -d
docker compose -p energia-analytics -f src\docker-compose-analytics.yml ps -a
python src\analytics\download_e_redes_parquet.py
```

**Criar a tabela apenas se ela ainda não existir.** O job deve ser avaliado antes de repetir para não alterar uma tabela que já contém dados:

```cmd
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --execute "SHOW TABLES FROM iceberg.e_redes"
```

Se a tabela existir, executar diretamente os testes. Se não existir, consultar primeiro a [secção 9 do guia Iceberg](e_redes_iceberg_trino.md). Com a tabela existente, executar os 11 testes SQL:

```cmd
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_e_redes.sql > documentacao\relatorio\03_validacao_trino_sql.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
```

### 6.1. Open-Meteo no Iceberg

Com a curated do Open-Meteo gravada (secção 5) e a stack analítica levantada, ver [`07_iceberg_trino.md`](ingestao/open_meteo/07_iceberg_trino.md):

```cmd
python src\analytics\download_open_meteo_parquet.py
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/open_meteo_to_iceberg.py
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_open_meteo.sql > documentacao\relatorio\04_validacao_open_meteo_trino.txt 2>&1
```

O job não sobrescreve tabelas existentes (apenas valida); `--recriar` no fim do `spark-submit` recria-as de propósito.

## 6A. MongoDB (NoSQL)

Ver [`06_mongodb.md`](ingestao/open_meteo/06_mongodb.md). Precisa dos JSON RAW do Open-Meteo no SeaweedFS.

```cmd
python -m pip install pymongo
docker compose -p energia-nosql -f src\docker-compose-nosql.yml up -d
python src\nosql\open_meteo_to_mongodb.py
python src\nosql\mongodb_demo.py > documentacao\relatorio\evidencia_mongodb.txt
```

## 7. Limitações e cuidados de entrega

O MongoDB e a curated/Iceberg do Open-Meteo foram demonstrados a 12/12/2026 (evidências em `documentacao/relatorio`). A junção SQL das três fontes está validada (16 680 linhas, zero sem clima/população). **Não há ainda uma tabela Iceberg materializada com o resultado da junção**; esta é uma tarefa posterior e não um requisito obrigatório da Parte I.

As evidências devem ser guardadas em `documentacao/relatorio`, distinguindo capturas de ecrã autênticas de transcrições textuais convertidas em imagens.

## 8. Fecho da Parte I em 13/12/2026 — consultas adicionais

Após carregar as três tabelas no mesmo catálogo, guardar as consultas adicionais de integração e repetir testes sem escrita:

```cmd
docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_integracao_3_fontes.sql > documentacao\relatorio\06_validacao_integracao_3_fontes.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
```

O teste de 13/12/2026 demonstrou 16 680 correspondências E-REDES × Open-Meteo × PORDATA e 0 faltas. O script acrescenta a validação de chaves, de cobertura por ano e a aplicação de consumo anual por habitante **sem multiplicar indevidamente a população por 12**.

Para atualizar a evidência real do MongoDB depois da carga inicial:

```cmd
python src\nosql\mongodb_demo.py > documentacao\relatorio\evidencia_mongodb.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
```

Este script altera dados de teste conforme descrito no guia NoSQL. Não incluir logs de conversas privadas no repositório.
