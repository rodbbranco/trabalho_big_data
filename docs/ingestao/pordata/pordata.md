# Pipeline batch e curadoria de dados — PORDATA

**Projeto Integrado de Big Data | 2026/2027**  
**Tema:** Análise do Consumo de Energia Elétrica em Portugal: Relação com as Condições Meteorológicas e a População Residente  
**Âmbito:** Portugal Continental, 2021–2025  
**Estado:** pipeline executada de ponta a ponta em 38,92 segundos. O Parquet foi validado por leitura direta no SeaweedFS. Ver [evidência da execução e da validação](../../evidencias/evidencia_pordata_curated.txt).

## 1. Objetivo e enquadramento

Implementar uma pipeline reproduzível de recolha, armazenamento e preparação dos dados anuais da população residente por concelho. Os resultados destinam-se à posterior integração com os consumos elétricos da E-REDES e os dados meteorológicos do Open-Meteo.

Esta etapa responde aos requisitos da primeira entrega relativos à ingestão batch, Object Storage compatível com S3, organização em zonas e armazenamento em Parquet. A tabela Iceberg e o sistema NoSQL são requisitos adicionais ainda não concluídos por esta pipeline.

A ingestão é batch porque processa um conjunto finito de dados históricos numa execução discreta, sem um fluxo contínuo de eventos. Não requer Kafka, Spark ou um agendador. A atualização da fonte é anual e pode incluir revisões históricas; a execução é desencadeada manualmente através de `pipeline.py`, mas as quatro etapas decorrem automaticamente, sem intervenção manual quando os seletores funcionam. Não existe agendamento periódico.

## 2. Arquitetura e responsabilidades

```mermaid
flowchart TD
    O[pipeline.py: orquestração] -.-> P[PORDATA: tabela filtrada]
    P --> Q[Playwright: download XLSX]
    Q --> R[Pandas e OpenPyXL: conversão CSV]
    R --> A[CSV PORDATA local]
    A --> B[Python + boto3: ingestão batch]
    B --> C[SeaweedFS: raw / CSV]
    C --> D[Pandas: filtragem, tipos e unpivot]
    E[CSV de centroides CAOP2025] --> F[Merge por nome do concelho]
    D --> F
    F --> G[Controlos de qualidade]
    G --> H[PyArrow: Parquet em memória]
    H --> I[SeaweedFS: curated / Parquet]
```

| Componente | Responsabilidade |
|---|---|
| Docker Compose | Definir e executar a infraestrutura local |
| SeaweedFS | Armazenamento de objetos através de API S3 |
| AWS CLI | Inicialização dos buckets |
| Python 3.13.17 | Execução dos scripts de ingestão e transformação |
| Playwright / Chromium | Navegação, consentimento de cookies e download automático do XLSX |
| OpenPyXL | Leitura do XLSX pelo Pandas |
| subprocess | Orquestração sequencial dos scripts Python |
| boto3 | Leitura e escrita de objetos S3 |
| Pandas | Manipulação tabular e integração geográfica |
| PyArrow | Serialização colunar em Parquet |
| BytesIO | Fluxo binário em memória para evitar ficheiros temporários |
| Apache Iceberg / Trino | Gestão de tabelas e consultas SQL (etapa futura) |

## 3. Estrutura do projeto

Executar os comandos PowerShell na raiz do repositório. O código da PORDATA encontra-se em [`src/ingest/pordata`](../../../src/ingest/pordata).

```text
src/
├── data/
│   ├── e-redes/
│   ├── open_meteo/
│   │   └── centroides/
│   │       ├── centroides_concelhos.py
│   │       └── concelhos_centroides.csv
│   └── pordata/
│       ├── pordata_download.xlsx
│       └── populacao_por_municipio_2021-2025.csv
├── ingest/
│   └── pordata/
│       ├── pipeline.py           # Orquestrador
│       ├── download.py              # Download automático do XLSX com Playwright
│       ├── convert.py              # Conversão e preparação estrutural do XLSX para CSV
│       ├── batch.py              # Script de ingestão / raw
│       └── transform.py           # Script de curadoria / curated (parquet)
├── tests/pordata/validate_pordata_curated.py
├── lib/
│   └── py-pordata.txt           # dependências Python da PORDATA 
└── docker-compose.yml
```

## 4. Configuração do Object Storage

### 4.1. Ambiente

- Windows, PowerShell e Docker Desktop/Engine.
- Docker: 29.8.2; Docker Compose: 5.6.0 (versões observadas).
- SeaweedFS: 4.50 (versão reportada nos logs).

```powershell
docker --version
docker compose version
docker run --rm hello-world
```

Os dois primeiros comandos apresentam as versões instaladas. O último inicia um contentor de teste e remove-o após a execução, confirmando que o Docker Engine funciona.

### 4.2. Docker Compose utilizado

```yaml
services:
  seaweedfs:
    image: chrislusf/seaweedfs:latest
    container_name: energy-seaweedfs
    command: server -dir=/data -s3
    ports:
      - "127.0.0.1:9333:9333"
      - "127.0.0.1:8888:8888"
      - "127.0.0.1:8333:8333"
    volumes:
      - seaweedfs_data:/data
    restart: unless-stopped

  s3-init:
    image: public.ecr.aws/aws-cli/aws-cli:latest
    depends_on:
      - seaweedfs
    environment:
      AWS_ACCESS_KEY_ID: any
      AWS_SECRET_ACCESS_KEY: any
      AWS_DEFAULT_REGION: us-east-1
    entrypoint: [ "/bin/sh", "-c" ]
    command:
      - |
        until aws --endpoint-url http://seaweedfs:8333 s3 ls >/dev/null 2>&1; do echo "A aguardar SeaweedFS..."; sleep 2; done
        for b in raw curated analytics; do
          aws --endpoint-url http://seaweedfs:8333 s3 mb s3://$$b || true
        done
        aws --endpoint-url http://seaweedfs:8333 s3 ls
    restart: "no"

volumes:
  seaweedfs_data:
```

A configuração executa os componentes do SeaweedFS num único contentor. O Master gere os volumes, o Volume Server guarda os dados, o Filer organiza os objetos e metadados e o S3 Gateway disponibiliza a API compatível com S3.

| Porta | Interface | Endereço local |
|---|---|---|
| 9333 | Master | http://localhost:9333 |
| 8888 | Filer | http://localhost:8888 |
| 8333 | S3 Gateway | http://localhost:8333 |

O mapeamento para `127.0.0.1` restringe a exposição das portas ao computador local. Dentro da rede Docker, `s3-init` utiliza o nome do serviço `seaweedfs` em vez de `localhost`.

O serviço `s3-init` aguarda uma resposta bem-sucedida da AWS CLI (`s3 ls`) e cria os três buckets com `s3 mb`. `$$b` preserva a variável para interpretação pela shell do contentor. `|| true` permite continuar quando o comando falha, mas também oculta falhas reais de criação; esta é uma limitação a corrigir. `depends_on` apenas ordena o arranque, não garante disponibilidade. O ciclo de espera não tem timeout.

As credenciais `any` são valores de desenvolvimento usados pelo cliente, não uma autenticação efetiva configurada no servidor. As tags `latest` também devem ser substituídas por versões ou digests verificados para reprodução futura.

### 4.3. Arranque e testes

```powershell
docker compose -f .\src\docker-compose.yml config
docker compose -f .\src\docker-compose.yml up -d
docker compose -f .\src\docker-compose.yml ps
docker compose -f .\src\docker-compose.yml logs --tail=50 seaweedfs
docker compose -f .\src\docker-compose.yml logs s3-init
```

| Comando | Finalidade |
|---|---|
| `config` | Validar e apresentar a configuração Compose |
| `up -d` | Criar e iniciar os serviços em segundo plano |
| `ps` | Consultar o estado dos contentores |
| `logs` | Consultar mensagens de execução |

Durante os testes iniciais, foram criados buckets através de pedidos HTTP PUT, e foi carregado um objeto `test.txt`. A listagem geral anónima devolveu uma lista vazia apesar de os buckets aparecerem no Filer. O acesso direto a `raw`, a escrita e a leitura do objeto funcionaram. A causa concreta da discrepância na listagem geral não foi confirmada.

```powershell
curl.exe -i http://localhost:8333/raw
curl.exe http://localhost:8333/raw/test.txt
```

O primeiro pedido lista os objetos e apresenta os cabeçalhos HTTP; o segundo devolve o conteúdo do objeto. O teste de persistência foi confirmado pelo utilizador:

```powershell
docker compose -f .\src\docker-compose.yml down
docker volume ls
docker compose -f .\src\docker-compose.yml up -d
curl.exe http://localhost:8333/raw/test.txt
```

`down` remove contentores e rede, preservando o volume nomeado; `up -d` recria os serviços e volta a associar esse volume. Não utilizar `down -v` para este teste, pois remove os volumes do projeto e os respetivos dados.

### 4.4. Zonas de armazenamento

| Bucket | Finalidade |
|---|---|
| raw | Preservar o CSV convertido sem alterações durante a ingestão |
| curated | Dados filtrados, normalizados e preparados em Parquet |
| analytics | Resultados analíticos ou tabelas integradas (a preencher posteriormente) |

Os buckets são contentores lógicos; os segmentos separados por `/` nas chaves S3 são prefixos, não diretórios tradicionais obrigatórios.

## 5. Ambiente Python e dependências

A primeira instalação de Python utilizada não disponibilizava `venv`. Os comandos seguintes usam Python 3.13.17 e criam o ambiente virtual na raiz do repositório.

```powershell
py -3.13 -m venv .venv
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
.\.venv\Scripts\Activate.ps1
python --version
python -m pip install -r .\src\lib\py-pordata.txt
python -m playwright install chromium
```

- `-m` executa um módulo Python; `venv` cria um ambiente isolado.
- A política `RemoteSigned` com âmbito `Process` aplica-se apenas à sessão PowerShell atual e foi necessária devido ao bloqueio de scripts de ativação.
- `pip install -r` instala as dependências indicadas no ficheiro.
- `playwright install chromium` instala o browser necessário, separadamente das bibliotecas Python.
- `pip check` verifica a compatibilidade das dependências instaladas.

Dependências diretas da pipeline PORDATA ([`src/lib/py-pordata.txt`](../../../src/lib/py-pordata.txt)), com as versões comunicadas pelo utilizador:

```text
boto3==1.44.19
openpyxl==3.1.5
pandas==3.1.2
playwright==1.65.3
pyarrow==26.0.1
```

As dependências transitivas são instaladas pelo pip. Para registar todas as versões do ambiente, pode usar-se `python -m pip freeze`; num ambiente partilhado, o resultado inclui bibliotecas de outras pipelines. BeautifulSoup e requests não são necessários à implementação PORDATA atual; requests pode continuar a ser necessário para outros datasets. O ambiente `.venv` não deve ser distribuído com o código.

## 6. Caracterização da entrada PORDATA

| Campo | Descrição |
|---|---|
| Fonte | PORDATA — População residente: total |
| Produtor estatístico | INE |
| Granularidade temporal | Anual |
| Período | 2021–2025 |
| Formato de exportação da fonte | XLSX |
| Formato utilizado na ingestão | CSV convertido, separado por vírgulas |
| Estrutura | Wide format: uma coluna por ano |
| Linhas observadas | 310 |
| Colunas observadas | 7 |
| Municípios após filtragem | 278 |
| Licenciamento | Acesso público; condições específicas de reutilização/redistribuição a confirmar |

Indicador: https://www.pordata.pt/municipios/populacao+residente+total-359

Tabela previamente filtrada utilizada no download: https://www.pordata.pt/db/municipios/ambiente+de+consulta/tabela/5844763

Excerto confirmado do CSV:

```csv
Âmbito Geográfico,Zona,2021,2022,2023,2024,2025
NUTS I,Continente,"10,004,872","10,268,102","10,565,885","10,789,350","10,895,373"
NUTS II,Norte,"3,602,399","3,640,337","3,708,349","3,758,646","3,784,230"
NUTS III,Alto Minho,"231,607","233,800","239,127","242,638","244,098"
Município,Arcos de Valdevez,"20,347","20,012","20,281","20,429","20,446"
```

As aspas protegem as vírgulas internas, que representam separadores de milhares, não separadores decimais. Os dados agregados NUTS são preservados na zona raw, mas excluídos da zona curated para evitar misturar níveis geográficos.

### 6.1. Download automático (`download.py`)

A exportação manual foi inicialmente investigada através do separador Network do browser. O clique desencadeia um POST para `/db/municipios/ambiente+de+consulta/tabela`, com resposta HTTP 200 e MIME type `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`. A tentativa de reproduzir o formulário com requests e BeautifulSoup devolveu HTML, mesmo sem redirecionamentos. Não foi determinada a causa exata. Optou-se pelo Playwright para executar o JavaScript e gerir a sessão como um browser normal.

```python
from pathlib import Path
from playwright.sync_api import sync_playwright
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

URL = "https://www.pordata.pt/db/municipios/ambiente+de+consulta/tabela/5844763"
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
OUTPUT_PATH = ROOT_DIR / "data" / "pordata" / "pordata_download.xlsx"

with sync_playwright() as p:
    browser = p.chromium.launch(headless=False)
    page = browser.new_page(accept_downloads=True)
    page.goto(URL, wait_until="domcontentloaded")

    try:
        page.get_by_role("button", name="Permitir todos", exact=True).click(timeout=15000)
        print("Cookies accepted.")
    except PlaywrightTimeoutError:
        print("Cookie consent button not found.")

    export_link = page.locator("a[href*='wt2$wtWorkspaceMode$wt3$wt143']")
    with page.expect_download(timeout=120000) as download_info:
        export_link.click()

    download = download_info.value
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    download.save_as(str(OUTPUT_PATH))
    print(f"Download completed: {OUTPUT_PATH}")
    browser.close()
```

`goto` abre a tabela já filtrada; `get_by_role` identifica o botão de consentimento pelo nome acessível; `expect_download` aguarda o evento de download; `save_as` grava o ficheiro original. Os cookies são geridos pelo browser, sem valores de sessão fixos no código. O consentimento mostrado corresponde ao botão confirmado pelo utilizador. O timeout do botão não distingue ausência do aviso de uma falha de identificação; se o aviso continuar a bloquear a exportação, a etapa poderá falhar. Os seletores dependem do HTML da fonte. `headless=False` permite observar o browser; `headless=True` pode ser adotado depois de validado separadamente.

### 6.2. Conversão para CSV (`convert.py`)

O XLSX inclui cabeçalhos, agregados e metainformação que não constam do CSV anterior. A conversão seleciona a folha Quadro, normaliza os cabeçalhos e conserva os níveis NUTS e Município para manter a compatibilidade com a curadoria existente. O Excel original permanece no disco local.

```python
from pathlib import Path
import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
DATA_DIR = ROOT_DIR / "data" / "pordata"
INPUT_PATH = DATA_DIR / "pordata_download.xlsx"
OUTPUT_PATH = DATA_DIR / "populacao_por_municipio_2021-2025.csv"

df = pd.read_excel(INPUT_PATH, sheet_name="Quadro", header=12,
                   usecols="A:G", nrows=311)
df.columns = ["Âmbito Geográfico", "Zona", "2021", "2022", "2023", "2024", "2025"]
df = df[df["Âmbito Geográfico"].isin(["NUTS I", "NUTS II", "NUTS III", "Município"])].copy()

for year in ["2021", "2022", "2023", "2024", "2025"]:
    df[year] = df[year].map(lambda value: f"{int(value):,}")

if df.shape != (310, 7):
    raise ValueError(f"Unexpected CSV dimensions: {df.shape}")

df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8-sig")
print(f"Conversion completed: {OUTPUT_PATH}")
print(df.shape)
```

`header=12` indica a linha 13, `usecols` delimita sete colunas e `nrows=311` limita a leitura. `isin` exclui níveis que não pertencem ao CSV pretendido. A formatação com vírgula preserva a representação esperada pelo `transform.py`. A validação de dimensões é uma proteção adicional proposta nesta documentação, não confirmada no script local. O CSV substitui o ficheiro anterior. O utilizador confirmou o funcionamento isolado dos scripts; a estrutura do Excel pode mudar, pelo que a posição do cabeçalho, o número de linhas e os seletores devem ser revistos caso a fonte seja alterada.

A zona raw recebe o CSV já convertido, não uma cópia binária do XLSX original. Para preservar integralmente a proveniência no Data Lake, poderá futuramente guardar-se também o XLSX em raw.

## 7. Ingestão batch para raw

O script seguinte reproduz a ingestão realizada. Assume que se encontra em [`src/ingest/pordata`](../../../src/ingest/pordata) e que o CSV local tem o nome final confirmado.

```python
from pathlib import Path
import boto3

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
FILE_PATH = ROOT_DIR / "data" / "pordata" / "populacao_por_municipio_2021-2025.csv"

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:8333",
    aws_access_key_id="any",
    aws_secret_access_key="any",
    region_name="us-east-1"
)

try:
    s3.upload_file(
        str(FILE_PATH),
        "raw",
        "pordata/populacao_por_municipio_2021-2025.csv"
    )
    print("PORDATA ingestion completed successfully.")
except Exception as e:
    print(f"PORDATA ingestion failed: {e}")
    raise
```

`Path(__file__).resolve()` determina o caminho absoluto do script. Os três `.parent` regressam a `src`, tornando a localização do dataset independente do diretório de execução. `boto3.client` configura o acesso à API S3 local; `upload_file` recebe o caminho do ficheiro, o bucket e a chave do objeto. Não interpreta nem transforma o CSV.

`except` captura a exceção, apresenta a mensagem e `raise` relança-a, permitindo que a execução termine com erro. Foi também testada a provocação de uma exceção deliberada durante o desenvolvimento; essa instrução não deve permanecer no código final.

A partir da raiz do repositório:

```powershell
python .\src\ingest\pordata\batch.py
```

A partir da própria pasta [`src/ingest/pordata`](../../../src/ingest/pordata), basta `python batch.py`, ajustando o nome caso o script existente seja diferente.

Destino confirmado:

```text
s3://raw/pordata/populacao_por_municipio_2021-2025.csv
```

## 8. Curadoria: da zona raw para curated

A curadoria lê diretamente o objeto armazenado em raw, em vez de voltar a utilizar o CSV local da PORDATA. O ficheiro de centroides constitui uma exceção: nesta implementação, é lido localmente como referência auxiliar.

### 8.1. Extração e inspeção

```python
response = s3.get_object(
    Bucket="raw",
    Key="pordata/populacao_por_municipio_2021-2025.csv"
)
df = pd.read_csv(response["Body"])
```

`get_object` devolve o conteúdo e os metadados do objeto. `read_csv` interpreta o conteúdo e cria um DataFrame em memória. Os métodos `head()`, `shape` e `dtypes` permitem observar os primeiros registos, dimensões e tipos. A primeira execução confirmou `(310, 7)` e todas as colunas com tipo `str`.

### 8.2. Filtragem geográfica e normalização inicial

```python
df = df[df["Âmbito Geográfico"] == "Município"].copy()
df = df.drop(columns=["Âmbito Geográfico"])
df = df.rename(columns={"Zona": "municipality"})
```

O primeiro passo utiliza Boolean Indexing: uma condição produz uma série de booleanos que seleciona as linhas pretendidas. `.copy()` cria uma cópia dos dados filtrados. `drop` elimina a coluna que deixou de ser necessária; `rename` altera o nome da coluna através de um dicionário.

Resultado observado: 278 linhas após excluir 32 agregados; posteriormente, seis colunas.

### 8.3. Conversão dos valores populacionais

```python
years = ["2021", "2022", "2023", "2024", "2025"]
for year in years:
    df[year] = df[year].str.replace(",", "").astype(int)
```

O ciclo percorre os nomes das cinco colunas, não os valores dos anos. `df[year]` seleciona uma Series inteira. As operações de texto e conversão aplicam-se aos valores da coluna sem um ciclo explícito pelas linhas. Assim, cinco iterações transformam 1390 valores. Exemplo: `"20,347"` → `"20347"` → `20347`.

### 8.4. Transformação wide para long (unpivot)

```python
df = df.melt(
    id_vars=["municipality"],
    value_vars=years,
    var_name="year",
    value_name="population"
)
df["year"] = df["year"].astype(int)
```

`id_vars` preserva o identificador geográfico; `value_vars` seleciona as colunas a transformar em linhas; `var_name` guarda os nomes dessas colunas; `value_name` guarda os valores. A conversão posterior do ano é necessária porque os nomes originais das colunas eram strings.

Antes:

| municipality | 2021 | 2022 | 2023 | 2024 | 2025 |
|---|---:|---:|---:|---:|---:|
| Arcos de Valdevez | 20347 | 20012 | 20281 | 20429 | 20446 |

Depois:

| municipality | year | population |
|---|---:|---:|
| Arcos de Valdevez | 2021 | 20347 |
| Arcos de Valdevez | 2022 | 20012 |
| Arcos de Valdevez | 2023 | 20281 |
| Arcos de Valdevez | 2024 | 20429 |
| Arcos de Valdevez | 2025 | 20446 |

A granularidade passa de uma linha por município para uma linha por município e ano: 278 × 5 = 1390 linhas. A estrutura facilita filtros, agregações e joins por ano.

## 9. Integração geográfica com os centroides

O Open-Meteo recebe coordenadas geográficas. Para que os dados meteorológicos sejam relacionáveis com a PORDATA e a E-REDES, utiliza-se o código de concelho como identificador comum.

A referência local `src/data/open_meteo/centroides/concelhos_centroides.csv` apresenta as colunas:

| Campo | Descrição |
|---|---|
| concelho_cod | Código do concelho (texto) |
| concelho_nome | Nome do concelho |
| lat | Latitude |
| lon | Longitude |
| metodo_ponto | Método de seleção do ponto |
| area_km2 | Área em km² |
| fonte | DGT CAOP2025 Continente |

```python
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
CENTROIDES_PATH = ROOT_DIR / "data" / "open_meteo" / "centroides" / "concelhos_centroides.csv"
centroids = pd.read_csv(CENTROIDES_PATH, dtype={"concelho_cod": str})
centroids = centroids[["concelho_cod", "concelho_nome"]]
centroids = centroids.rename(columns={
    "concelho_cod": "municipality_id",
    "concelho_nome": "municipality"
})
df = df.merge(centroids, on="municipality", how="left")
```

O `dtype` preserva zeros iniciais (por exemplo, `0101`). Selecionam-se apenas as colunas necessárias. O `merge` é equivalente a um LEFT JOIN: conserva todas as observações da PORDATA e acrescenta o código correspondente. A execução confirmou zero registos sem correspondência e manteve 1390 linhas.

As coordenadas não são copiadas para a tabela populacional. O script meteorológico deverá preservar o código do concelho que originou cada pedido à API. A integração futura deverá utilizar o código e a granularidade temporal apropriada, não igualdade entre coordenadas. A meteorologia de um centroide é uma aproximação espacial e não representa necessariamente todo o território municipal. A utilização da CAOP2025 para anos anteriores também deve ser documentada como referência geográfica adotada.

## 10. Esquema final e qualidade

As colunas foram renomeadas em português, em `snake_case`, sem espaços ou acentos:

```python
df = df.rename(columns={
    "municipality_id": "concelho_cod",
    "municipality": "concelho_nome",
    "year": "ano",
    "population": "populacao"
})
df = df[["concelho_cod", "concelho_nome", "ano", "populacao"]]
```

| Coluna | Pandas | Tipo SQL apresentado pelo leitor | Descrição |
|---|---|---|---|
| concelho_cod | str | VARCHAR | Identificador oficial do concelho, com zeros iniciais |
| concelho_nome | str | VARCHAR | Nome do concelho |
| ano | int64 | BIGINT | Ano de referência (2021–2025) |
| populacao | int64 | BIGINT | Número de residentes |

Chave lógica: `(concelho_cod, ano)`. Não é uma restrição de chave primária imposta pelo ficheiro Parquet.

Exemplo observado após o merge:

| concelho_cod | concelho_nome | ano | populacao |
|---|---|---:|---:|
| 1601 | Arcos de Valdevez | 2021 | 20347 |
| 1602 | Caminha | 2021 | 16028 |
| 1603 | Melgaço | 2021 | 7552 |

### 10.1. Controlos de qualidade

Foram executados controlos de contagem, cardinalidade, valores nulos, duplicados e população não positiva. A execução reportou:

```text
Unmatched municipalities: 0
Total records: 1390
Unique municipalities: 278
Unique years: 5
Null values: 0
Duplicate records: 0
Invalid population: 0
All data quality checks passed.
```

O código seguinte consolida as verificações e utiliza a chave oficial para detetar duplicados. O script apresentado anteriormente utilizava o nome; a mudança para o código foi recomendada e está incorporada na versão de referência deste documento, sem afirmar que essa alteração específica foi novamente executada.

```python
if len(df) != 1390:
    raise ValueError("Unexpected number of records.")
if df["concelho_cod"].nunique() != 278:
    raise ValueError("Unexpected number of municipalities.")
if set(df["ano"]) != set(range(2021, 2026)):
    raise ValueError("Unexpected years.")
if df.isna().any().any():
    raise ValueError("Dataset contains null values.")
if df.duplicated(subset=["concelho_cod", "ano"]).any():
    raise ValueError("Dataset contains duplicate records.")
if (df["populacao"] <= 0).any():
    raise ValueError("Dataset contains invalid population values.")
```

`nunique` conta valores distintos; `isna` identifica nulos; `duplicated` procura repetições da chave; `any` verifica a existência de pelo menos um caso verdadeiro. As contagens são específicas do período e do âmbito atual. As verificações não substituem a reconciliação com a fonte oficial nem detetam todos os erros semânticos possíveis.

## 11. Serialização e armazenamento em Parquet

```python
from io import BytesIO

buffer = BytesIO()
df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
buffer.seek(0)
s3.upload_fileobj(
    buffer,
    "curated",
    "pordata/populacao_por_municipio_2021-2025.parquet"
)
```

Parquet é um formato de ficheiro colunar e tipado que permite compressão e leitura seletiva de colunas. Foi escolhido para os dados preparados, mantendo o CSV convertido em raw. `BytesIO` cria um fluxo binário em memória; `to_parquet` serializa o DataFrame através de PyArrow; Snappy é o algoritmo de compressão escolhido; `index=False` evita guardar o índice do Pandas como coluna. `seek(0)` reposiciona o cursor para o início antes do upload. `upload_fileobj` recebe o fluxo, ao contrário de `upload_file`, que recebe um caminho local.

Destino final:

```text
s3://curated/pordata/populacao_por_municipio_2021-2025.parquet
```

O ficheiro Parquet fornecido tem 17 565 bytes (aproximadamente 17,15 KiB). O screenshot do leitor Parquet confirmou 1390 linhas, quatro colunas e os tipos apresentados no esquema, incluindo códigos com zeros iniciais. Não foi feita uma nova leitura independente do binário neste ambiente por indisponibilidade de PyArrow/DuckDB; a validação de conteúdo baseia-se nos outputs do script e na inspeção realizada pelo utilizador.

## 12. Script consolidado de curadoria (`transform.py`)

Versão de referência baseada no código apresentado e nas alterações discutidas. Mantém a nomenclatura final e a estrutura de pastas existentes.

```python
from pathlib import Path
from io import BytesIO
import boto3
import pandas as pd

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:8333",
    aws_access_key_id="any",
    aws_secret_access_key="any",
    region_name="us-east-1"
)

# Read raw data from S3
response = s3.get_object(
    Bucket="raw",
    Key="pordata/populacao_por_municipio_2021-2025.csv"
)
df = pd.read_csv(response["Body"])

# Filter municipalities and normalize columns
df = df[df["Âmbito Geográfico"] == "Município"].copy()
df = df.drop(columns=["Âmbito Geográfico"])
df = df.rename(columns={"Zona": "municipality"})

# Convert population values to integers
years = ["2021", "2022", "2023", "2024", "2025"]
for year in years:
    df[year] = df[year].str.replace(",", "").astype(int)

# Convert wide to long format
df = df.melt(
    id_vars=["municipality"],
    value_vars=years,
    var_name="year",
    value_name="population"
)
df["year"] = df["year"].astype(int)

# Load municipality reference data
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
CENTROIDES_PATH = ROOT_DIR / "data" / "open_meteo" / "centroides" / "concelhos_centroides.csv"
centroids = pd.read_csv(CENTROIDES_PATH, dtype={"concelho_cod": str})
centroids = centroids[["concelho_cod", "concelho_nome"]]
centroids = centroids.rename(columns={
    "concelho_cod": "municipality_id",
    "concelho_nome": "municipality"
})
df = df.merge(centroids, on="municipality", how="left")

# Final Portuguese schema
df = df.rename(columns={
    "municipality_id": "concelho_cod",
    "municipality": "concelho_nome",
    "year": "ano",
    "population": "populacao"
})
df = df[["concelho_cod", "concelho_nome", "ano", "populacao"]]

# Data quality checks
print("Unmatched municipalities:", df["concelho_cod"].isna().sum())
print("Total records:", len(df))
print("Unique municipalities:", df["concelho_cod"].nunique())
print("Unique years:", df["ano"].nunique())
print("Null values:", df.isna().sum().sum())
print("Duplicate records:", df.duplicated(subset=["concelho_cod", "ano"]).sum())
print("Invalid population:", (df["populacao"] <= 0).sum())

if len(df) != 1390:
    raise ValueError("Unexpected number of records.")
if df["concelho_cod"].nunique() != 278:
    raise ValueError("Unexpected number of municipalities.")
if set(df["ano"]) != set(range(2021, 2026)):
    raise ValueError("Unexpected years.")
if df.isna().any().any():
    raise ValueError("Dataset contains null values.")
if df.duplicated(subset=["concelho_cod", "ano"]).any():
    raise ValueError("Dataset contains duplicate records.")
if (df["populacao"] <= 0).any():
    raise ValueError("Dataset contains invalid population values.")
print("All data quality checks passed.")

# Serialize and upload curated data
buffer = BytesIO()
df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
buffer.seek(0)
s3.upload_fileobj(buffer, "curated", "pordata/populacao_por_municipio_2021-2025.parquet")
print("PORDATA transformation completed successfully.")
```

## 13. Orquestração e verificação de ponta a ponta

### 13.1. Orquestrador (`pipeline.py`)

Executa as quatro etapas pela ordem definida, usando o mesmo interpretador Python do ambiente virtual. Uma falha com código de saída diferente de zero impede a execução das etapas seguintes.

```python
from pathlib import Path
import subprocess
import sys
import time

BASE_DIR = Path(__file__).resolve().parent
STEPS = ["download.py", "convert.py", "batch.py", "transform.py"]


def run_pipeline():
    start_time = time.perf_counter()
    print("Starting PORDATA pipeline...")

    for step in STEPS:
        print(f"\nRunning: {step}")
        try:
            subprocess.run([sys.executable, "-u", str(BASE_DIR / step)],
                           cwd=BASE_DIR, check=True)
            print(f"Completed: {step}")
        except subprocess.CalledProcessError:
            print(f"Pipeline failed at: {step}")
            sys.exit(1)

    elapsed_time = time.perf_counter() - start_time
    print("\nPipeline completed successfully.")
    print(f"Total execution time: {elapsed_time:.2f} seconds")


if __name__ == "__main__":
    run_pipeline()
```

`subprocess.run` espera que cada processo termine; `sys.executable` reutiliza o Python ativo; `-u` evita buffering da saída; `cwd` fixa o diretório de trabalho; `check=True` transforma uma saída de erro em exceção; `perf_counter` mede a duração total. O orquestrador não inicia o SeaweedFS, não faz rollback, não agenda execuções e não implementa retries. Os scripts precisam de propagar os erros para que a interrupção funcione.

### 13.2. Execução normal

A partir da raiz do repositório, com o ambiente virtual ativo:

```powershell
docker compose -f .\src\docker-compose.yml up -d
docker compose -f .\src\docker-compose.yml ps -a
docker compose -f .\src\docker-compose.yml logs s3-init
python -u .\src\ingest\pordata\pipeline.py
```

Confirmar que o SeaweedFS está ativo, que o serviço auxiliar terminou e que os três buckets existem. O `s3-init` pode ocultar falhas de criação devido a `|| true`, pelo que a existência dos buckets deve ser confirmada. O Filer permite inspeção visual em http://localhost:8888/buckets/.

### 13.3. Validação segura sem eliminar os volumes partilhados

**Importante:** neste projeto há dados partilhados da E-REDES, Open-Meteo e PORDATA no SeaweedFS. **Não executar `docker compose down -v` no ambiente conjunto.** Esse comando apaga volumes e pode destruir os dados que outros elementos já carregaram.

Sem eliminar armazenamento, validar a infraestrutura e repetir o pipeline apenas quando se pretende reescrever os objetos PORDATA:

```powershell
# Executar a partir da raiz do repositório
docker compose -f .\src\docker-compose.yml ps -a
docker compose -f .\src\docker-compose.yml logs s3-init
python -u .\src\ingest\pordata\pipeline.py
curl.exe -i http://localhost:8333/raw
curl.exe -i http://localhost:8333/curated
```

Se for indispensável ensaiar uma reconstrução inteiramente limpa, criar um **projeto Docker isolado com volumes próprios**, diferente da instância partilhada. Não executar nenhum comando de remoção sobre a instância `energy-seaweedfs` nem sobre o seu volume.

Critérios de aceitação: download sem intervenção, CSV com 310 linhas e sete colunas, objeto raw existente, Parquet com 1390 registos e quatro colunas, zero nulos, duplicados ou populações inválidas. A reconstrução integral em ambiente isolado não está demonstrada pelos resultados atualmente arquivados. O download e a conversão devem terminar com sucesso antes da transformação.

O [teste de qualidade](../../../src/tests/pordata/validate_pordata_curated.py) valida o Parquet no SeaweedFS. Executar `python src/tests/pordata/validate_pordata_curated.py`. Consultar também os [resultados do Trino](../../evidencias/evidencia_pordata_trino.txt).

Teste complementar proposto para execução local:

```python
from io import BytesIO
import boto3
import pandas as pd

s3 = boto3.client("s3", endpoint_url="http://localhost:8333",
                  aws_access_key_id="any", aws_secret_access_key="any",
                  region_name="us-east-1")
response = s3.get_object(Bucket="curated", Key="pordata/populacao_por_municipio_2021-2025.parquet")
df = pd.read_parquet(BytesIO(response["Body"].read()), engine="pyarrow")
print(df.shape)
print(df.dtypes)
print(df.head())
```

## 14. Decisões arquiteturais, limitações e evolução

| Aspeto | Decisão atual e implicações |
|---|---|
| Processamento | Pandas em memória; adequado ao pequeno volume da PORDATA. Não demonstra processamento distribuído. |
| Idempotência | A mesma chave S3 é reutilizada; uma nova escrita bem-sucedida substitui o objeto anterior em vez de acrescentar linhas. Não existe histórico de lotes nem garantia de idempotência perante alterações nas entradas. |
| Aquisição | Playwright automatiza a exportação; dependência dos seletores e da estrutura do XLSX. |
| Orquestração | Execução sequencial local, sem agendamento, retries ou rollback. |
| Rastreabilidade | Raw conserva o CSV convertido, mas a chave fixa permite substituição. Futuramente, adicionar batch_id, instante de ingestão e versão/checksum das fontes. |
| Particionamento | Um único ficheiro Parquet para 1390 observações. Particionar por concelho criaria ficheiros pequenos desnecessários; reconsiderar por ano se o volume justificar. |
| Replicação | Um contentor e um volume local; não foi configurada nem demonstrada replicação entre nós. |
| Consistência | Escrita e leitura subsequente foram testadas. Não foram avaliadas garantias distribuídas nem concorrência. |
| Persistência | Volume Docker nomeado preserva dados após recriação do contentor. Não equivale a backup nem alta disponibilidade. |
| Segurança | Ambiente local, sem autenticação efetiva ou encriptação SSE-S3 configurada. Não adequado a produção. |
| Referência geográfica | CSV de centroides lido localmente; para rastreabilidade integral, preservar também a referência geográfica em Object Storage. |
| Licenciamento | Confirmar termos de reutilização antes de redistribuir datasets no repositório. |
| Integração temporal | População anual poderá ser associada aos meses do mesmo ano; meteorologia horária/diária deverá ser agregada antes do join mensal para evitar multiplicação de consumos. |

O consumo total por residente é um indicador territorial, não uma medição do consumo doméstico individual. A integração com meteorologia deve distinguir correlação de causalidade.

## 15. Resultados e evidências

| Etapa | Resultado observado |
|---|---|
| Docker / SeaweedFS | Contentor iniciado, endpoint S3 respondeu HTTP 200 |
| Buckets | raw, curated e analytics visíveis no Filer |
| Persistência | Teste de recriação confirmado pelo utilizador |
| Download e conversão | Funcionamento individual confirmado pelo utilizador |
| Orquestração E2E após reset | Teste previsto; resultado ainda por confirmar |
| Ingestão | CSV carregado na zona raw |
| Extração | 310 × 7 |
| Filtragem | 278 × 7 |
| Remoção da coluna geográfica | 278 × 6 |
| Conversão de população | Cinco colunas int64 |
| Unpivot | 1390 × 3 |
| Merge geográfico | 1390 × 4; zero correspondências em falta |
| Controlos | Zero nulos, duplicados e populações inválidas reportados |
| Curadoria | Upload Parquet confirmado |
| Inspeção visual | 1390 registos, quatro colunas; códigos com zeros iniciais |
