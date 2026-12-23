# PORDATA no Apache Iceberg e no Trino

> Após a integração mensal, consultar a [Gold anual e respetiva validação](../../transformacao/18_gold_anual_pordata.md).


A tabela `populacao_anual` contém uma linha por concelho e ano. Entre 2021 e 2025, os 278 concelhos de Portugal continental correspondem a **1 390 registos**. Se a tabela já estiver criada, avançar para a secção 4 para validar a carga sem repetir a escrita.

## 1. Do Parquet à tabela anual

A [pipeline de ingestão](pordata.md) prepara o Parquet no SeaweedFS. A criação da tabela Iceberg é uma operação separada.

| Etapa | Localização |
|---|---|
| Parquet preparado | `s3://curated/pordata/populacao_por_municipio_2021-2025.parquet` |
| Cópia local para o Spark | `src/analytics/input/pordata_populacao.parquet` |
| Ficheiro no contentor Spark | `/opt/work/input/pordata_populacao.parquet` |
| Dados e metadados Iceberg | `s3://analytics/warehouse/pordata/populacao_anual/` |
| Nome no Spark | `energia.pordata.populacao_anual` |
| Nome no Trino | `iceberg.pordata.populacao_anual` |

O Spark e o Trino usam nomes locais diferentes para o mesmo catálogo REST. O catálogo guarda a referência aos metadados da tabela. O SeaweedFS guarda os ficheiros Parquet em `data/` e os metadados dos snapshots em `metadata/`.

## 2. Confirmar o ambiente e a existência da tabela

Executar os comandos em PowerShell, na raiz do repositório, com o ambiente virtual ativo e o SeaweedFS em execução. O [README](../../../readme.md) descreve a instalação das dependências. Confirmar primeiro a rede do SeaweedFS.

```powershell
docker inspect energy-seaweedfs --format '{{json .NetworkSettings.Networks}}'
```

O exemplo usa a rede `src_default` e o projeto Compose `energia-analytics`. Ajustar a rede se o comando anterior indicar outro nome. Manter o mesmo nome de projeto entre sessões para reutilizar o volume do catálogo.

```powershell
$env:SEAWEEDFS_NETWORK = "src_default"
docker compose -p energia-analytics -f src/docker-compose-analytics.yml up -d
docker compose -p energia-analytics -f src/docker-compose-analytics.yml ps
```

Quando o Trino e o Iceberg REST estiverem saudáveis, procurar a tabela.

```powershell
docker exec energia-analytics-trino-1 trino --execute "SELECT table_name FROM iceberg.information_schema.tables WHERE table_schema = 'pordata' AND table_name = 'populacao_anual'"
```

- Se aparecer `populacao_anual`, avançar para a secção 4.
- Se a consulta terminar sem linhas num ambiente novo, seguir a secção 3.
- Se a tabela já existia e desapareceu, confirmar o volume do catálogo antes de escrever. Os projetos `energia-analytics` e `energy-analytics` usam volumes distintos. Preservar os ficheiros existentes no warehouse enquanto se identifica o catálogo correto.

## 3. Criar a tabela pela primeira vez

Validar o objeto no SeaweedFS. Só avançar se todas as verificações passarem.

```powershell
python src/tests/pordata/validate_pordata_curated.py
```

O [script de transferência](../../../src/analytics/download_pordata_parquet.py) atualiza a cópia local que o [Docker Compose](../../../src/docker-compose-analytics.yml) disponibiliza ao Spark em modo de leitura. Se a transferência falhar, interromper a execução para evitar carregar uma cópia antiga.

```powershell
python src/analytics/download_pordata_parquet.py
if ($LASTEXITCODE -ne 0) { throw "Falhou a transferência do Parquet." }
docker exec energia-analytics-spark-iceberg-1 spark-submit /opt/work/jobs/pordata_to_iceberg.py
```

O [job PySpark](../../../src/analytics/jobs/pordata_to_iceberg.py) cria o namespace `pordata` se necessário e usa `.create()` para criar a tabela. A mensagem esperada é `Tabela criada: energia.pordata.populacao_anual`. Uma nova execução da ingestão atualiza o CURATED, mas a tabela Iceberg mantém os dados da carga anterior até ser explicitamente atualizada.

## 4. Validar no Trino

O [script SQL](../../../src/analytics/sql/validate_pordata.sql) executa sete consultas de leitura. O comando seguinte mostra os resultados e guarda uma cópia datada em `logs/validacao/`.

```powershell
New-Item -ItemType Directory -Force -Path logs/validacao | Out-Null
$log = "logs/validacao/pordata-$(Get-Date -Format yyyyMMdd-HHmmss).txt"
Get-Content src/analytics/sql/validate_pordata.sql -Raw -Encoding UTF8 |
    docker exec -i energia-analytics-trino-1 trino --file /dev/stdin --output-format ALIGNED |
    Tee-Object -FilePath $log
if ($LASTEXITCODE -ne 0) { throw "Falhou a execução das consultas no Trino." }
```

O código de saída confirma a execução do SQL. Para avaliar a qualidade dos dados, comparar os valores devolvidos com os resultados de referência.

| Teste | Resultado observado em 22/12/2026 |
|---|---|
| 01. Descoberta da tabela | `populacao_anual` |
| 02. Cobertura anual | 278 registos em cada ano de 2021 a 2025 |
| 03. Chave composta por `concelho_cod` e `ano` | 0 chaves duplicadas |
| 04. Campos obrigatórios e população | 0 linhas com nulos e 0 populações iguais ou inferiores a zero |
| 05. Cobertura por concelho | 278 concelhos e 0 com anos em falta |
| 06. Códigos municipais | 0 códigos inválidos e 655 registos com zero inicial |
| 07. Último snapshot | Operação `append` com 1 390 registos |

O snapshot da reconstrução de 22/12/2026 tem o identificador `1230665541602492167`. A [evidência original de 12/12/2026](../../evidencias/evidencia_pordata_trino.txt) corresponde a outra criação da tabela. O identificador e a data podem mudar entre cargas.

## 5. Integração na Parte II

O [job Gold](../../../src/analytics/jobs/energia_gold.py) associa a população anual ao consumo mensal através de `concelho_cod` e `ano`. O código municipal é texto com quatro dígitos para preservar zeros iniciais. A coluna `concelho_nome` identifica o município nas consultas e `populacao` representa o número de residentes.

Na Gold, a mesma população aparece nos 12 meses de cada concelho e ano. Para calcular o consumo anual por habitante, confirmar que os 12 meses têm o mesmo valor de população, somar os consumos mensais e dividir por esse valor uma única vez. A [consulta Q2](../../../src/analytics/sql/consultas_gold_parte_II.sql) aplica este cálculo. O indicador inclui o consumo das atividades económicas do município.
