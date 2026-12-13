# Implementação integral — E-REDES, SeaweedFS, Apache Iceberg, Spark e Trino

**UC:** Big Data · Mestrado em Informática Aplicada · IPSantarém/ESGTS  
**Projeto de grupo:** Consumo de energia elétrica em Portugal (2021–2025)  
**Atualizado:** 12 de dezembro de 2026  
**Estado comprovado:** fluxo E-REDES → RAW → CURATED → Iceberg → Trino, com consultas e validações executadas.  
**Fora do âmbito comprovado nesta componente:** ingestão e união efetiva de Open-Meteo/PORDATA e persistência NoSQL/MongoDB.

> **Importante:** este documento é um guia para reproduzir o processamento da E-REDES **e** configurar a infraestrutura Apache Iceberg/Spark/Trino. Os valores observados são os do ambiente de testes do grupo. Os nomes de redes Docker, IPs e caminhos do utilizador **não são portáveis** e devem ser ajustados. O Compose analítico utiliza o SeaweedFS já existente: não se deve destruir volumes para repetir os passos.

## 1. Objetivo, delimitação e granularidade

Pretendeu-se construir uma camada de dados pesquisável através de SQL com consumos faturados de energia elétrica disponibilizados pela E-REDES, agregados por **concelho e mês** entre janeiro de 2021 e dezembro de 2025. O recorte contém os **278 concelhos do território continental**, com **60 meses por concelho**, totalizando **16 680 observações**.

O projeto global prevê enriquecer os consumos com temperaturas históricas (Open-Meteo) e população anual por concelho (PORDATA). Esses dois fluxos são responsabilidade de outros elementos do grupo; a respetiva integração não é demonstrada por este guia.

A **chave lógica** da tabela de factos é `(concelho_cod, ano, mes)`. A variável `consumo_kwh` é representada como decimal com três casas, preservando a precisão dos dados da origem.

### 1.1 Percurso dos dados

```text
API de dados abertos E-REDES
   |  Exportação CSV com filtro 2021-01 a 2025-12
   v
Python raw.py ---------------> SeaweedFS | bucket raw
   |                            s3://raw/e-redes/consumos-2021-2025.csv
   v
Python curated.py -----------> SeaweedFS | bucket curated
   |                            s3://curated/e-redes/concelhos.parquet
   |                            s3://curated/e-redes/consumo_mensal_2021-2025.parquet
   v
Cópia temporária do Parquet (read-only) → Spark
   |                                             |
   |                   catálogo REST Apache Iceberg ← Trino (SQL)
   v                                             ^
SeaweedFS | bucket analytics -------------------|
   s3://analytics/warehouse/e_redes/consumo_mensal_2021_2025
   (ficheiros de dados Parquet + metadados Iceberg + snapshots)
```

A cópia do Parquet CURATED para a pasta local [`src/analytics/input`](../../../src/analytics/input) serve apenas para leitura do Spark; **não é uma quarta zona nem uma nova fonte de verdade**.

## 2. Organização do repositório

```text
trabalho_big_data/
├── src/
│   ├── docker-compose.yml                     # SeaweedFS + inicialização de buckets
│   ├── docker-compose-analytics.yml           # Iceberg REST + Spark + Trino
│   ├── ingest/e_redes/
│   │   ├── raw.py                              # API -> CSV RAW S3
│   │   └── curated.py                          # CSV -> Parquet CURATED S3
│   ├── data/open_meteo/centroides/
│   │   └── concelhos_centroides.csv           # 278 codigos de referência
│   ├── tests/e_redes/                       # Testes de reconciliação
│   └── analytics/
│       ├── download_e_redes_parquet.py
│       ├── input/                           # Criada na transferência do Parquet
│       ├── jobs/e_redes_to_iceberg.py
│       ├── spark-defaults.conf
│       ├── trino/iceberg.properties
│       └── sql/validate_e_redes.sql
└── docs/
    ├── evidencias/
    │   ├── evidencia_e_redes_trino.txt
    │   └── imagens/
    └── ingestao/e_redes/
        ├── e_redes.md
        └── e_redes_iceberg_trino.md
```

**Atenção à integração:** o `docker-compose.yml` original do grupo é preservado. Os três serviços analíticos residem num **segundo** ficheiro Compose. Evita conflitos com o nome fixo do container `energy-seaweedfs`.

## 3. Pré-requisitos e preparação no Windows CMD

- Windows com Docker Desktop ativo (motor Linux/WSL2) e acesso ao CMD.
- Python com `boto3` e `pyarrow` para os scripts RAW/CURATED e a transferência S3.
- Repositório do grupo clonado; na execução documentada, a branch era `20261211_e-redes`.
- Recurso [`src/data/open_meteo/centroides/concelhos_centroides.csv`](../../../src/data/open_meteo/centroides/concelhos_centroides.csv) disponível para validar os 278 códigos territoriais.
- Portas locais 8333 (S3), 18181 (catálogo REST) e 8085 (Trino) livres; caso contrário, adaptar o Compose.

No **CMD**, a partir da raiz do repositório, se ainda não existir um ambiente Python:

```cmd
py -m venv .venv
.venv\Scripts\activate.bat
python -m pip install boto3 pyarrow
```

**Ambiente realmente usado no teste:** o venv externo `%LOCALAPPDATA%\TrabalhoBD_Eredes_venv`, com Python 3.13, `boto3` e `pyarrow` instalados. Não é obrigatório reproduzir o mesmo caminho: interessa executar `python` num ambiente com essas dependências.

### 3.1 Arranque seguro do SeaweedFS

O Compose inicial do projeto contém `seaweedfs` e `s3-init`; este último cria os buckets **raw**, **curated** e **analytics**. Se o grupo **já tem** o container e respetivos dados, não iniciar um segundo projeto com outro nome, porque `container_name: energy-seaweedfs` pode entrar em conflito.

```cmd
docker ps -a --filter "name=energy-seaweedfs"
docker start energy-seaweedfs
docker inspect energy-seaweedfs --format "{{json .NetworkSettings.Networks}}"
```

O comando `docker start` é apenas para o caso de o container existir mas se encontrar parado. Se já estiver `Up`, não precisa de ser repetido. No ambiente validado em 12/12/2026, a rede era:

```text
bigdata-teste-20261210-224510_default
```

Noutro computador poderá ser diferente. Para uma instalação **nova**, sem container nem volumes anteriores, pode criar-se o projeto base com um nome de Compose consistente, por exemplo:

```cmd
docker compose -p energia-base -f src\docker-compose.yml up -d
```

Nessa instalação nova, o nome provável da rede é `energia-base_default`, **mas deve ser confirmado com `docker inspect`**. Os buckets só ficam disponíveis após a execução bem-sucedida de `s3-init`.

**Nunca usar nesta reprodução:** `docker compose down -v`, `docker volume prune` ou `docker system prune`, porque podem eliminar dados e metadados. O volume S3 preexistente tem de ser preservado.

### 3.2 Endpoints e buckets

| Destino | Endereço / função |
|---|---|
| S3 no host Windows | `http://localhost:8333` |
| S3 entre containers na rede | `http://seaweedfs:8333` |
| Catálogo REST no host | `http://localhost:18181` |
| Catálogo REST entre containers | `http://iceberg-rest:8181` |
| Trino no host | `http://localhost:8085` |
| Bucket RAW | `s3://raw/` |
| Bucket CURATED | `s3://curated/` |
| Bucket ANALYTICS | `s3://analytics/` |

As credenciais `any`/`any` e a região `us-east-1` são **apenas de laboratório**. Não representam autenticação de produção.

## 4. Ingestão RAW: [`src/ingest/e_redes/raw.py`](../../../src/ingest/e_redes/raw.py)

O script utiliza o dataset público da E-REDES `3-consumos-faturados-por-municipio-ultimos-10-anos` na API Opendatasoft, pedindo uma exportação CSV filtrada por:

```text
data >= '2021-01' and data <= '2025-12'
```

**Lógica implementada:**

1. Obtém o CSV remoto, ou usa `--ficheiro` para validar uma exportação local.
2. Lê como `utf-8-sig`, delimitador `;`.
3. Verifica as colunas obrigatórias: `data`, `concelho`, `coddistritoconcelho`, `energia_ativa_kwh`.
4. Confirma a existência de exatamente **60 meses distintos** (`2021-01` a `2025-12`).
5. Envia para `s3://raw/e-redes/consumos-2021-2025.csv`, com `ContentType=text/csv`.
6. Verifica o tamanho do objeto S3 com `head_object`.

```cmd
python src\ingest\e_redes\raw.py
```

Para validar um CSV sem o reenviar:

```cmd
python src\ingest\e_redes\raw.py --ficheiro "C:\caminho\consumos.csv" --so-validar
```

Na execução armazenada, o RAW continha **268 899 registos** (CSV de **27 309 981 bytes**). A repetição da ingestão pode atualizar o objeto no caminho original; efetuar apenas quando necessário.

## 5. Preparação CURATED: [`src/ingest/e_redes/curated.py`](../../../src/ingest/e_redes/curated.py)

O script lê o CSV RAW **diretamente do SeaweedFS**, sem voltar a descarregar a API, e produz dois ficheiros Parquet:

```cmd
python src\ingest\e_redes\curated.py
```

### 5.1 Regras da transformação

1. Confirma consistência entre `data`, `ano` e `mes` e limita o período a 2021–2025.
2. Converte `energia_ativa_kwh` para `Decimal`, verificando finitude e precisão de 0,001 kWh.
3. Trata códigos municipais como **texto**, evitando perder zeros iniciais.
4. Compara os códigos de concelho com os **278 códigos de referência** do CSV de centroides e confirma o prefixo do código do distrito.
5. Consolida os registos por `(concelho_cod, ano, mes)`, somando níveis e subdivisões de origem, sem arredondamento binário.
6. Separa as linhas cujo concelho começa por `OUTROS`; contabiliza a energia, mas **não atribui artificialmente** essa parcela a um dos 278 concelhos.
7. Concilia exatamente os totais: **municipal + OUTROS = RAW**.
8. Escreve dois ficheiros Parquet no bucket `curated`, com compressão **Snappy**, volta a lê-los e compara o conteúdo.

### 5.2 Objetos criados

| Objeto | Granularidade / finalidade | Observações |
|---|---|---|
| `s3://curated/e-redes/concelhos.parquet` | 1 linha/concelho | 278 linhas; códigos e nomes territoriais |
| `s3://curated/e-redes/consumo_mensal_2021-2025.parquet` | 1 linha/concelho/ano/mês | 16 680 linhas; consumo `DECIMAL(20,3)` |

**Snappy na zona CURATED** e **ZSTD na tabela Iceberg ANALYTICS** são compressões diferentes, escolhidas em etapas diferentes do pipeline.

### 5.3 Reconciliação efetivamente observada

| Métrica RAW/CURATED | Valor |
|---|---:|
| Registos RAW | 268 899 |
| Registos `OUTROS` | 1 477 |
| Registos individuais RAW com energia negativa | 305 |
| Registos mensais CURATED | 16 680 |
| Total RAW | 230 494 351 778,000 kWh |
| Parcela `OUTROS` | 2 804 599 357,247 kWh |
| Parcela dos municípios | 227 689 752 420,753 kWh |
| Desvio da reconciliação | **0,000 kWh** |

Os 305 valores negativos individuais não foram apagados na contabilização RAW. Nenhum consumo mensal **agregado** ficou negativo na tabela analítica. Não foi apurada a causa dos valores negativos na fonte.

### 5.4 Verificar novamente RAW e CURATED

Os testes do repositório foram executados com sucesso no ambiente validado:

```cmd
python src\tests\e_redes\validate_raw_curated_e_redes.py
python src\tests\e_redes\validate_curated_e_redes.py
```

Os dois scripts encontram-se em [src/tests/e_redes](../../../src/tests/e_redes). **Não corrigir erros simplesmente removendo os registos negativos**; o objetivo é a reconciliação exata.

## 6. Infraestrutura analítica: Iceberg REST, Spark e Trino

O ficheiro [`src/docker-compose-analytics.yml`](../../../src/docker-compose-analytics.yml) contém apenas três serviços analíticos e liga-os à rede **externa** do SeaweedFS existente.

| Serviço / imagem validada | Função |
|---|---|
| `apache/iceberg-rest-fixture:1.10.1` | Catálogo REST Iceberg; guarda estado em SQLite num volume Docker |
| `tabulario/spark-iceberg:3.5.5_1.8.1` | Apache Spark 3.5.5 com bibliotecas Iceberg; cria e lê a tabela |
| `trinodb/trino:484` | Motor de consulta SQL sobre o mesmo catálogo REST |

### 6.1 Catálogo REST e persistência

O catálogo é configurado com `CATALOG_WAREHOUSE=s3://analytics/warehouse`, `CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO`, endpoint S3 `http://seaweedfs:8333`, acesso por path-style e `CATALOG_URI=jdbc:sqlite:/catalog/iceberg_rest.db?journal_mode=WAL`. O volume Docker `energia-analytics_iceberg_catalog` **persiste o SQLite** que guarda o registo das tabelas. Os ficheiros e metadados Iceberg persistem na zona S3 `analytics`.

**Distinção importante:** possuir um volume persistente não significa demonstrar redundância física nem replicação multi-nó. A imagem REST fixture é adequada a este laboratório, não deve ser apresentada como arquitetura de produção.

### 6.2 Spark e Apache Iceberg

O ficheiro [`src/analytics/spark-defaults.conf`](../../../src/analytics/spark-defaults.conf) define:

- `spark.sql.catalog.energia` → `org.apache.iceberg.spark.SparkCatalog`;
- `spark.sql.catalog.energia.type=rest` e URI `http://iceberg-rest:8181`;
- warehouse `s3://analytics/warehouse` e implementação `S3FileIO`;
- endpoint `http://seaweedfs:8333`, path-style, região `us-east-1`;
- execução local de laboratório com `local[2]`.

O **Apache Iceberg** é um formato de tabela, não um motor de SQL ou um servidor de dados. A tabela contém metadados, snapshots e ficheiros Parquet geridos pelo catálogo; o **Spark** é quem processa e escreve os dados.

### 6.3 Trino

O ficheiro [`src/analytics/trino/iceberg.properties`](../../../src/analytics/trino/iceberg.properties) define `connector.name=iceberg` e `iceberg.catalog.type=rest`, apontando para o **mesmo catálogo REST** que o Spark. Também configura acesso S3 ao SeaweedFS. No Trino, a tabela aparece sob o catálogo `iceberg`; no Spark, o alias configurado é `energia`.

| Operação | Nome totalmente qualificado |
|---|---|
| Spark | `energia.e_redes.consumo_mensal_2021_2025` |
| Trino | `iceberg.e_redes.consumo_mensal_2021_2025` |

Os nomes diferem apenas no **alias local do catálogo**; a tabela subjacente é a mesma.

## 7. Arranque dos serviços analíticos — comandos completos

Na raiz do projeto, identificar a rede exata do SeaweedFS e defini-la no CMD. **O nome abaixo é um exemplo real do ambiente testado, não um valor universal**:

```cmd
set SEAWEEDFS_NETWORK=bigdata-teste-20261210-224510_default
```

```cmd
docker compose -p energia-analytics -f src\docker-compose-analytics.yml config --services
docker compose -p energia-analytics -f src\docker-compose-analytics.yml up -d
docker compose -p energia-analytics -f src\docker-compose-analytics.yml ps -a
```

A variável deve ser definida **na mesma janela CMD** onde se correm os comandos Docker. O resultado de `config --services` deverá incluir `iceberg-rest`, `spark-iceberg` e `trino`. Na validação real, o catálogo Iceberg e o Trino ficaram `healthy`; o Spark permaneceu `Up`.

Se houver erro de imagem, rede ou serviço em reinicialização, analisar os logs sem remover volumes:

```cmd
docker compose -p energia-analytics -f src\docker-compose-analytics.yml logs --tail=100 iceberg-rest
docker compose -p energia-analytics -f src\docker-compose-analytics.yml logs --tail=100 spark-iceberg
docker compose -p energia-analytics -f src\docker-compose-analytics.yml logs --tail=100 trino
```

## 8. Transferência controlada CURATED → Spark

A leitura direta `s3://curated/...` pelo Spark foi substituída, nesta implementação, por uma **cópia de leitura** local para simplificar as dependências do leitor Parquet. O script Python usa `boto3`, descarregando o objeto com endpoint S3 do host `localhost:8333`:

```cmd
python src\analytics\download_e_redes_parquet.py
```

**Resultado realmente observado:** `src\analytics\input\consumo_mensal_2021-2025.parquet` com **157 561 bytes**. O Compose monta a pasta local como `/opt/work/input:ro` no container Spark. O ficheiro é temporário e deve ser excluído do Git.

**Atenção:** num checkout limpo sem o objeto Parquet em S3, o download irá falhar. Nesse caso executar antes as etapas RAW e CURATED, nunca criar dados fictícios apenas para fazer o job arrancar.

## 9. Criação da tabela Iceberg com PySpark

Executar o job **dentro do container Spark**:

```cmd
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/e_redes_to_iceberg.py
```

O ficheiro [`src/analytics/jobs/e_redes_to_iceberg.py`](../../../src/analytics/jobs/e_redes_to_iceberg.py) realiza os seguintes passos:

1. Lê `/opt/work/input/consumo_mensal_2021-2025.parquet`.
2. Valida **16 680 linhas**, **278 municípios** e consumo total **227689752420.753 kWh**.
3. Cria o namespace do catálogo REST, se necessário: `energia.e_redes`.
4. Se a tabela ainda não existe, cria-a como **Iceberg v2**, **particionada por `ano`**; se já existe, evita sobrescrevê-la.
5. Consulta a tabela recém-criada e confirma novamente a contagem e o total.

**Output real de 12/12/2026:**

```text
FONTE: 16680 registos, 278 municipios, 227689752420.753 kWh
... Committing append with 5 new data files ...
... Committed snapshot 6085330178261395655 (MergeAppend)
TABELA ICEBERG CRIADA: energia.e_redes.consumo_mensal_2021_2025
ICEBERG: 16680 registos, 227689752420.753 kWh
VALIDACAO ICEBERG E-REDES: SUCESSO
SparkContext is stopping with exitCode 0
```

O snapshot acima corresponde à execução de teste indicada; **uma execução nova cria IDs diferentes**. A operação registada adicionou **5 ficheiros de dados**, preservando a granularidade mensal da tabela.

### 9.1 Porquê Iceberg em vez de somente Parquet?

Os ficheiros Parquet da zona CURATED são ficheiros de dados isolados. O Iceberg acrescenta **metadados de tabela**, **schema**, **snapshots** e **gestão transacional** dos ficheiros. Isto permite que motores distintos, como Spark e Trino, encontrem a mesma tabela de forma coerente. **Trino não é o armazenamento**; consulta os ficheiros através dos metadados do Iceberg e do endpoint S3.

## 10. Estrutura final — confirmada no Trino

```sql
CREATE TABLE iceberg.e_redes.consumo_mensal_2021_2025 (
    distrito_cod varchar,
    distrito_nome varchar,
    concelho_cod varchar,
    concelho_nome varchar,
    ano integer,
    mes integer,
    consumo_kwh decimal(20, 3)
)
WITH (
    compression_codec = 'ZSTD',
    format = 'PARQUET',
    format_version = 2,
    location = 's3://analytics/warehouse/e_redes/consumo_mensal_2021_2025',
    partitioning = ARRAY['ano']
);
```

O Spark escreve dados em Parquet; a tabela usa compressão **ZSTD** e **Iceberg v2**. A partição por `ano` organiza fisicamente os ficheiros por ano de referência, permitindo a **potencial** eliminação de partições irrelevantes durante a consulta, conforme o plano escolhido pelo motor.

### 10.1 Dicionário de dados

| Coluna | Tipo Trino | Semântica | Observação |
|---|---|---|---|
| `distrito_cod` | `varchar` | Código do distrito | Texto para preservar zeros iniciais |
| `distrito_nome` | `varchar` | Designação do distrito | Validada no processamento CURATED |
| `concelho_cod` | `varchar` | Código do concelho | Integra a chave lógica |
| `concelho_nome` | `varchar` | Designação do concelho | Dimensão territorial |
| `ano` | `integer` | Ano do consumo | 2021–2025; coluna de partição |
| `mes` | `integer` | Mês do consumo | 1–12; chave lógica |
| `consumo_kwh` | `decimal(20,3)` | Energia ativa agregada em kWh | Três casas decimais |

A chave `(concelho_cod, ano, mes)` é **validada por teste SQL**, mas não foi declarada como restrição `PRIMARY KEY` imposta pelo Iceberg.

## 11. Trino — comandos e resultados SQL efetivamente testados

O Trino aceita comandos SQL pelo executável instalado no container:

```cmd
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --execute "SHOW CATALOGS"
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --execute "SHOW TABLES FROM iceberg.e_redes"
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --execute "SHOW CREATE TABLE iceberg.e_redes.consumo_mensal_2021_2025"
```

Nas execuções de 12/12/2026, `SHOW CATALOGS` incluiu `iceberg` e `SHOW TABLES` devolveu `consumo_mensal_2021_2025`. Foram ainda executados, com sucesso, os **11 testes SQL** no ficheiro [`src/analytics/sql/validate_e_redes.sql`](../../../src/analytics/sql/validate_e_redes.sql):

| Verificação SQL | Resultado observado |
|---|---:|
| Contagem de registos | **16 680** |
| Concelhos distintos | **278** |
| Ano mínimo / máximo | **2021 / 2025** |
| Soma total `consumo_kwh` | **227 689 752 420,753 kWh** |
| Duplicados por código/ano/mês | **0** |
| Nulos essenciais | **0** |
| Períodos inválidos | **0** |
| Consumos mensais negativos | **0** |
| Concelhos sem 60 meses | **0** |
| Esquema/formatos/partição | **PARQUET, ZSTD, Iceberg v2, `ano`** |

### 11.1 Série anual obtida por SQL

```sql
SELECT ano, COUNT(*) AS registos,
       COUNT(DISTINCT concelho_cod) AS municipios,
       SUM(consumo_kwh) AS consumo_total_kwh
FROM iceberg.e_redes.consumo_mensal_2021_2025
GROUP BY ano ORDER BY ano;
```

| Ano | Registos | Municípios | Consumo (kWh) |
|---:|---:|---:|---:|
| 2021 | 3 336 | 278 | 44 038 494 060,210 |
| 2022 | 3 336 | 278 | 44 998 601 795,119 |
| 2023 | 3 336 | 278 | 45 193 550 966,288 |
| 2024 | 3 336 | 278 | 45 965 869 161,841 |
| 2025 | 3 336 | 278 | 47 493 236 437,295 |
| **Total** | **16 680** | **278 distintos** | **227 689 752 420,753** |

A variação acumulada 2021–2025 é aproximadamente **7,84%**. É uma análise **descritiva**: sem as outras fontes e variáveis de contexto não é possível estabelecer causalidade.

### 11.2 Executar o script `.sql`

O ficheiro SQL é para **Trino**, não para Microsoft SQL Server. Pode-se colar cada consulta no terminal interativo do Trino ou executar por `--execute`. Para ler o ficheiro inteiro pela entrada padrão no CMD, pode usar-se:

```cmd
type src\analytics\sql\validate_e_redes.sql | docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --file /dev/stdin
```

**Execução confirmada em 12/12/2026:** os 11 testes SQL foram executados pelo CMD com código de saída `0`, utilizando o ficheiro existente em [`src/analytics/sql/validate_e_redes.sql`](../../../src/analytics/sql/validate_e_redes.sql):

```cmd
if not exist logs\validacao mkdir logs\validacao
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_e_redes.sql > logs\validacao\e_redes.txt 2>&1
echo Codigo de saida: %ERRORLEVEL%
type logs\validacao\e_redes.txt
```

**Resultados adicionais (testes 07–11):** todos os 60 meses apresentam 278 concelhos, sem falhas de cobertura; nenhuma inconsistência entre código e designação territorial; zero designações em branco; consulta Top 10 devolveu 10 linhas; tabela de snapshots Iceberg devolveu um commit `append` com `16 680` registos, `5` ficheiros Parquet e `5` partições. Snapshot: `6085330178261395655` (2026-12-12 11:39:49 UTC). O ficheiro TXT referido acima guarda os resultados completos dos 11 testes.

## 12. Gestão de evidências e interpretação

As [evidências de referência](../../evidencias) ficam separadas das saídas locais em `logs/validacao/`.

| Ficheiro | Natureza | Demonstração |
|---|---|---|
| [evidencia_e_redes_trino.txt](../../evidencias/evidencia_e_redes_trino.txt) | Saída original do Trino, em texto | Os 11 testes SQL completos (código de saída confirmado `0`) |
| Log histórico sem cópia no repositório | Log original do Spark | Criação da tabela e commit Iceberg |
| [evidencia_02_iceberg_e_redes.png](../../evidencias/imagens/evidencia_02_iceberg_e_redes.png) | **Transcrição visual**, não screenshot original | Síntese da validação Spark/Iceberg |
| [image(20261212-112159).png](../../evidencias/imagens/image%2820261212-112159%29.png) | Captura existente no arquivo | Evidência do ambiente e execução documentada |
| [image(20261212-105205).png](../../evidencias/imagens/image%2820261212-105205%29.png) | Captura existente no arquivo | Evidência de etapas anteriores |

As restantes capturas encontram-se em [docs/evidencias/imagens](../../evidencias/imagens) e devem ser legendadas individualmente no relatório. Não classificar uma imagem formatada a partir de texto como captura direta do terminal. **Não repetir o job de criação da tabela Iceberg apenas para obter mais evidências:** pode tentar criar uma tabela já existente; confirmar primeiro o estado atual.

## 13. Relação com o trabalho global do grupo

- **Open-Meteo (a cargo de outro elemento):** converter temperatura histórica para uma periodicidade conciliável com `ano`/`mes`, relacionando os centroides municipais e a cobertura geográfica do dataset.
- **PORDATA (a cargo de outro elemento):** mapear população anual para `(concelho_cod, ano)`, verificar mudanças administrativas e valores em falta.
- **Tabela de integração planeada:** consumo mensal ↔ temperatura mensal ↔ população anual; só descrever como **implementada** depois de efetuar junções e testes no ambiente partilhado.
- **NoSQL:** a existência de SeaweedFS S3 não substitui, por si só, a demonstração de operações numa base NoSQL (p. ex., MongoDB). Esse requisito continua a exigir evidências próprias do grupo.
- **Consistência e tolerância a falhas:** o Iceberg fornece commits/snapshots transacionais; o ambiente documentado utiliza instâncias locais e **não demonstra** replicação multi-nó, failover ou disponibilidade de produção.

## 14. Problemas frequentes e medidas de segurança

| Problema | Causa provável | Procedimento seguro |
|---|---|---|
| Conflito `energy-seaweedfs` | Já existe container de outro projeto Compose | `docker ps -a`, identificar projeto existente, reutilizar; não forçar remoção |
| Rede S3 não encontrada | `SEAWEEDFS_NETWORK` incorreta | `docker inspect energy-seaweedfs ...`, definir a rede exata no CMD |
| `--file` / Parquet em falta no Spark | Cópia temporária ainda não criada | Executar `download_e_redes_parquet.py` |
| Conexão recusada `localhost:8333` | SeaweedFS parado ou endpoint inacessível | Verificar `docker ps` e porta exposta |
| Trino `health: starting` | Arranque ainda em curso | Consultar `ps -a` e logs; aguardar conclusão da inicialização |
| Spark encontra tabela existente | Proteção contra escrita repetida | Job apenas valida, não substitui a tabela |
| Ficheiros sem persistência | Volume apagado ou catálogo novo | Nunca executar `down -v`; manter o mesmo volume S3 e catálogo |

### 14.1 Checklist de entrega

- [x] Dataset E-REDES em `raw`.
- [x] Dois Parquet CURATED com qualidade/reconciliação confirmada.
- [x] Catálogo Iceberg REST saudável e partilhado por Spark/Trino.
- [x] Tabela Iceberg realmente criada com 16 680 registos.
- [x] Trino reconhece e consulta a tabela.
- [x] Todos os 11 testes SQL executados em 12/12/2026, com código de saída 0 e registos guardados.
- [x] Propriedades da tabela Iceberg verificadas.
- [x] Logs de evidência e guia de reprodução preparados.
- [ ] Integração e testes Open-Meteo/PORDATA (grupo).
- [ ] Escrita/leitura e evidências NoSQL (grupo).
- [ ] Integração/revisão dos ficheiros em `main` pelo grupo.

## 15. Referências técnicas e fontes de dados

- E-REDES, dados abertos: <https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/>
- Open-Meteo, API histórica: <https://open-meteo.com/en/docs/historical-weather-api>
- PORDATA, dados estatísticos: <https://www.pordata.pt/>
- Apache Iceberg: <https://iceberg.apache.org/>
- Apache Spark: <https://spark.apache.org/>
- Trino: <https://trino.io/docs/current/connector/iceberg.html>
- SeaweedFS: <https://github.com/seaweedfs/seaweedfs>
- Repositório do grupo: <https://github.com/rodbbranco/trabalho_big_data> (branch de trabalho `20261211_e-redes`).

**Atualização do estado:** configuração técnica testada em **12/12/2026**, usando Docker Desktop e o armazenamento SeaweedFS já existente. Os resultados numéricos reportados correspondem à execução efetivamente observada e não devem ser assumidos como universais se o dataset de origem vier a ser alterado.
