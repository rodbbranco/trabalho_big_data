UNIVERSIDADE POLITÉCNICA DE SANTARÉM

Escola Superior de Gestão e Tecnologia de Santarém

![Universidade Politécnica de Santarém](figuras/instituicao.png)

# CONSUMO DE ENERGIA ELÉTRICA EM PORTUGAL (2021–2025)

Arquitetura Big Data, ingestão, curadoria, armazenamento e exploração analítica

Mestrado em Informática Aplicada

Unidade Curricular: Big Data

Ano letivo 2026/2027

André Afonso Lourenço (240000186)

Gonçalo Amaro (260001536)

Rodrigo Branco (260001564)

Docente: Prof. Dr. Filipe Madeira

Santarém · 13 de dezembro de 2026

## Resumo

Neste projeto, analisámos os dados do consumo de energia elétrica nos 278 municípios de Portugal Continental entre 2021 e 2025, integrando três fontes heterogéneas: consumos faturados da E-REDES (mensais), observações meteorológicas históricas do Open-Meteo (diárias) e população residente da PORDATA (anual). A solução assenta em Python, Docker Compose, SeaweedFS compatível com S3, Parquet, Apache Spark, Apache Iceberg e Trino. O enfoque corresponde à primeira entrega, dedicada aos fundamentos, à ingestão batch e ao armazenamento.

Validámos o snapshot do Open-Meteo e confirmámos 1 390 pedidos completos, 507 628 observações concelho-dia e correspondência SHA-256 de todas as respostas. O ficheiro local PORDATA tem 310 linhas, incluindo 278 municípios, e apresenta correspondência territorial integral com os centroides. A E-REDES dispõe de 16 680 registos municipais mensais na tabela Iceberg, cujo consumo agregado é 227 689 752 420,753 kWh. Executámos onze consultas de validação no Trino e não detetámos duplicados, nulos essenciais ou lacunas temporais.

Implementámos a ingestão e a curadoria das três fontes. A meteorologia Open-Meteo foi convertida em Parquet anual (507 628 observações concelho-dia) e carregada em duas tabelas Apache Iceberg, diária e mensal, consultáveis no Trino. A população PORDATA foi carregada numa tabela Iceberg anual. Em 13/12/2026 validámos no mesmo Trino a junção E-REDES × Open-Meteo × PORDATA: 16 680 registos mensais de consumo, 16 680 correspondências climáticas, 16 680 correspondências populacionais e zero faltas em ambas as fontes. A componente NoSQL foi carregada em MongoDB com 1 390 documentos JSON (um por concelho e ano), índices específicos e demonstrações documentadas de operações. A tabela analítica integrada materializada, com indicadores adicionais, fica reservada à Parte II; a integração lógica em SQL já está comprovada.

Palavras-chave: Big Data; energia elétrica; Portugal; E-REDES; Open-Meteo; PORDATA; SeaweedFS; Parquet; Apache Iceberg; Trino; qualidade de dados.

## Abstract

This report describes a group Big Data project analysing electricity consumption across the 278 mainland Portuguese municipalities from 2021 to 2025. It combines heterogeneous monthly E-REDES data, daily historical Open-Meteo weather observations and annual PORDATA population statistics. The implemented architecture uses Python batch ingestion, Docker Compose, S3-compatible SeaweedFS object storage, Parquet, Apache Spark, Apache Iceberg and Trino.

We validated 1,390 municipality-year responses from Open-Meteo and converted the 507,628 daily records into annual Parquet files. The Iceberg catalogue contains E-REDES monthly consumption (16,680 records), Open-Meteo daily (507,628) and monthly (16,680) weather datasets, and PORDATA annual population (1,390). A Trino SQL join executed on 13 December 2026 matched all 16,680 electricity observations with both weather and population, with no unmatched records. MongoDB holds 1,390 source JSON documents. A persistent combined analytics table remains a future enhancement rather than a Part I prerequisite.

## Acrónimos e siglas

| Sigla | Designação |
| --- | --- |
| API | Application Programming Interface |
| CAOP | Carta Administrativa Oficial de Portugal |
| CSV | Comma-Separated Values |
| DTMN | Código oficial de distrito/município |
| ETL | Extract, Transform, Load |
| GeoJSON | Formato JSON para geometrias geográficas |
| HDD / CDD | Graus-dia de aquecimento / arrefecimento (Heating / Cooling Degree Days) |
| JSON | JavaScript Object Notation |
| NoSQL | Not Only SQL |
| REST | Representational State Transfer |
| S3 | Simple Storage Service (interface compatível) |
| SHA-256 | Algoritmo de resumo criptográfico |
| SQL | Structured Query Language |
| UTC | Coordinated Universal Time |
| WGS84 | Sistema geográfico EPSG:4326 |
| XLSX | Formato Office Open XML para folhas de cálculo |

## Índice

- [1. Introdução e objetivos](#sec-46)
- [2. Domínio, fontes e modelo de dados](#sec-60)
- [3. Arquitetura e infraestrutura](#sec-77)
- [4. Implementação técnica e explicação do código](#sec-91)
- [5. Validação e evidências](#sec-136)
- [6. Integração entre fontes e exploração analítica](#sec-172)
- [7. Particionamento, consistência, replicação e segurança](#sec-191)
- [8. Reprodutibilidade e guia de execução](#sec-200)
- [9. Estado da implementação face ao enunciado](#sec-218)
- [10. Conclusões e trabalho futuro](#sec-222)
- [Referências e fontes técnicas](#sec-225)
- [Anexo A — Inventário do código e das configurações](#sec-238)
- [Anexo B — Inventário de evidências originais](#sec-241)
- [Anexo C — Critérios de aceitação adicionais propostos](#sec-245)

<a id="sec-46"></a>

## 1. Introdução e objetivos

### 1.1. Problema de investigação

O consumo de eletricidade não se distribui uniformemente no território nem ao longo do ano. A estrutura socioeconómica, a concentração populacional e as condições meteorológicas podem contribuir para diferenças relevantes. A análise isolada de uma das fontes impede uma leitura comparável entre concelhos e períodos. O grupo propôs por isso reunir dados de consumo, meteorologia e população numa arquitetura analítica comum, com identificadores territoriais e temporais normalizados.

### 1.2. Objetivos e questões orientadoras

- Constituir uma base histórica 2021–2025 com dados provenientes de pelo menos duas fontes efetivamente distintas.

- Implementar ingestão batch, raw e curated em armazenamento de objetos compatível com S3.

- Preparar formatos colunares Parquet e pelo menos uma tabela Iceberg consultável.

- Assegurar rastreabilidade, qualidade e capacidade de reprodução dos processos.

- Preparar a futura análise da evolução dos consumos, da relação com o clima e do consumo por residente.

### 1.3. Adequação à abordagem Big Data

| Dimensão | Manifestação no projeto |
| --- | --- |
| Volume | 268 899 registos de origem E-REDES; 507 628 observações meteorológicas municipais diárias; PORDATA anual. |
| Variedade | CSV, XLSX e JSON de API; granularidades mensal, diária e anual; tipagem e chaves diferentes. |
| Velocidade | Fontes históricas e atualizadas periodicamente; ingestão batch, não streaming. |
| Veracidade | Faltas de correspondência territorial, revisões estatísticas, limites da API, extrapolação do clima de um ponto para um município. |
| Valor | Base para comparar consumos no território e estudar relações com população e variáveis meteorológicas. |

### 1.4. Âmbito da Parte I e método de validação

Na Parte I, construímos uma infraestrutura comum para recolher, preparar e consultar os dados da E-REDES, do Open-Meteo e da PORDATA. Para cruzar as três fontes, adotámos o concelho e o mês como unidade de análise. Agregámos as observações meteorológicas diárias por mês e associámos a cada mês a população residente do respetivo ano.

Nos dias 12 e 13 de dezembro de 2026, verificámos a cobertura territorial e temporal dos dados, procurámos duplicados e valores em falta e comparámos os totais de consumo antes e depois da agregação. No Trino, confirmámos que cada registo mensal de consumo tinha correspondência nas duas outras fontes. Reunimos os resultados destas verificações no anexo B. Para a Parte II, reservámos a criação de uma tabela persistente com os dados integrados e o cálculo de indicadores por habitante.

<a id="sec-60"></a>

## 2. Domínio, fontes e modelo de dados

### 2.1. E-REDES — consumos faturados

A E-REDES disponibiliza o conjunto “Consumos faturados por município — últimos 10 anos”, recolhido através da API de exportação Opendatasoft. O período é restringido por filtro de data de janeiro de 2021 a dezembro de 2025. O CSV da ingestão é separado por ponto e vírgula e inclui período, localização, nível de tensão e energia ativa faturada em kWh. O ficheiro RAW analisado na execução contém 268 899 linhas, das quais 1 477 pertencem a categorias territoriais “OUTROS”. Estas linhas são conservadas na origem e separadas da série municipal de 278 concelhos.

### 2.2. Open-Meteo — meteorologia histórica

A Historical Weather API do Open-Meteo responde em JSON, utilizando o modelo era5_seamless, fuso Europe/Lisbon e um ponto geográfico representativo por concelho. São recolhidas nove variáveis: temperatura média, máxima e mínima, temperatura aparente média, humidade relativa média, radiação solar diária, nebulosidade média, velocidade máxima do vento e precipitação diária. Um pedido corresponde a um concelho e a um ano. A granularidade diária permite agregação posterior ao mês, compatível com a E-REDES.

Ao validar o snapshot do Open-Meteo, contabilizámos 1 390 respostas, 2 780 ficheiros JSON (respostas e recibos), 278 concelhos em cada um dos cinco anos, 507 628 observações diárias previstas e zero valores nulos nas nove séries incluídas. Os 1 390 resumos SHA-256 dos JSON coincidem com os recibos; adicionalmente, as 2 780 entradas do MANIFEST.json coincidem com os respetivos tamanhos e SHA-256. O [registo de curadoria (EV-10)](../evidencias/evidencia_open_meteo_curated.txt) confirma que, em 12/12/2026, foram gravados sem erros cinco ficheiros Parquet na zona curated do SeaweedFS, um por ano de 2021 a 2025, com 278 concelhos por ano e 507 628 observações no total.

### 2.3. PORDATA — população residente

O indicador “População residente: total” é divulgado pela PORDATA com produção estatística do INE. A aplicação exporta dados para XLSX; o pipeline converte a folha “Quadro” num CSV de sete colunas: âmbito geográfico, zona e os valores anuais de 2021 a 2025. O CSV que gerámos contém 310 linhas: 278 municípios, 24 NUTS III, sete NUTS II e um agregado NUTS I. Os agregados são retidos em RAW mas removidos da tabela municipal preparada, evitando dupla contabilização.

Identificámos 278 nomes de municípios distintos no CSV e encontrámos correspondência para todos na tabela de centroides. A [evidência de execução e validação (EV-07)](../evidencias/evidencia_pordata_curated.txt) documenta a conclusão da pipeline em 38,92 segundos e a leitura direta do Parquet no SeaweedFS com PyArrow. A validação confirmou 1 390 registos município-ano, sem valores nulos, duplicados ou valores de população inválidos.

### 2.4. Referência territorial CAOP 2025

A DGT fornece a CAOP 2025. O script que desenvolvemos lê a camada de municípios, consolida geometria por DTMN e calcula um ponto representativo. A geometria é primeiro transformada para EPSG:3763, adequado ao cálculo de centroide e área; o ponto é convertido para WGS84/EPSG:4326 para utilização na API. Se o centroide geométrico cair fora do polígono, utiliza-se representative_point(). O CSV resultante contém 278 códigos territoriais únicos: 276 centroides e dois pontos representativos.

### 2.5. Granularidades, chaves e volumes

| Fonte | Unidade de observação | Chave lógica | Volume validado |
| --- | --- | --- | --- |
| E-REDES RAW | Linha de consumo faturado | data + território + categoria | 268 899 linhas |
| E-REDES CURATED/Iceberg | Concelho × mês | concelho_cod + ano + mes | 16 680 linhas |
| Open-Meteo RAW | Concelho × ano / listas diárias | concelho_cod + ano | 1 390 JSON + 1 390 recibos |
| Open-Meteo CURATED / Iceberg diária | Concelho × dia | concelho_cod + data | 507 628 linhas |
| Open-Meteo Iceberg mensal | Concelho × mês | concelho_cod + ano + mes | 16 680 linhas |
| Open-Meteo MongoDB | Documento concelho × ano | _id = concelho_cod + ano | 1 390 documentos |
| PORDATA origem | Região / município × 5 anos | âmbito + zona | 310 linhas |
| PORDATA municipal (pipeline) | Concelho × ano | concelho_cod + ano | 1 390 linhas validadas |

### 2.6. Dicionário de dados

A chave territorial comum a todas as tabelas é `concelho_cod`: o código DTMN da CAOP, com 4 caracteres e zeros iniciais (por exemplo, `0101`). Os nomes (`concelho_nome`) servem só para apresentação.

**iceberg.e_redes.consumo_mensal_2021_2025** — 16 680 linhas; chave `concelho_cod + ano + mes`; partição `ano`

| Campo | Tipo | Descrição |
| --- | --- | --- |
| concelho_cod | VARCHAR(4) | Código DTMN do concelho. |
| concelho_nome | VARCHAR | Nome do concelho segundo a E-REDES. |
| distrito_cod, distrito_nome | VARCHAR | Distrito do concelho. |
| ano, mes | INTEGER | Ano e mês civil da faturação. |
| consumo_kwh | DECIMAL(20,3) | Energia ativa faturada no mês (kWh), somada para todos os níveis de tensão; exclui as categorias "OUTROS". |

**iceberg.open_meteo.clima_diario** — 507 628 linhas; chave `concelho_cod + data`; partição `ano`

| Campo | Tipo | Unidade | Descrição |
| --- | --- | --- | --- |
| concelho_cod, concelho_nome | VARCHAR | — | Concelho. |
| data | DATE | — | Dia (fuso Europe/Lisbon). |
| ano, mes | INTEGER | — | Derivados de `data`; `ano` vem da partição. |
| temperature_2m_mean / _max / _min | DOUBLE | °C | Temperatura do ar a 2 m: média, máxima e mínima diárias. |
| apparent_temperature_mean | DOUBLE | °C | Temperatura aparente média, com o efeito do vento e da humidade. |
| relative_humidity_2m_mean | DOUBLE | % | Humidade relativa média. |
| shortwave_radiation_sum | DOUBLE | MJ/m² | Radiação solar de onda curta acumulada no dia. |
| cloud_cover_mean | DOUBLE | % | Nebulosidade média. |
| wind_speed_10m_max | DOUBLE | km/h | Velocidade máxima do vento a 10 m. |
| precipitation_sum | DOUBLE | mm | Precipitação acumulada. |
| lat_celula, lon_celula | DOUBLE | graus WGS84 | Centro da célula ERA5 devolvida pela API. |
| elevacao_m | DOUBLE | m | Altitude da célula. |
| modelo | VARCHAR | — | Modelo de reanálise (`era5_seamless`). |
| run_id, raw_sha256 | VARCHAR | — | Linhagem: execução da ingestão e hash do JSON de origem. |

**iceberg.open_meteo.clima_mensal** — 16 680 linhas; chave `concelho_cod + ano + mes` (igual à E-REDES); partição `ano`

| Campo | Tipo | Unidade | Descrição |
| --- | --- | --- | --- |
| n_dias | INTEGER | dias | Dias agregados no mês (28 a 31). |
| temp_media_c, temp_max_media_c, temp_min_media_c | DOUBLE | °C | Médias mensais das temperaturas diárias média, máxima e mínima. |
| temp_max_abs_c, temp_min_abs_c | DOUBLE | °C | Máxima e mínima absolutas do mês. |
| temp_aparente_media_c | DOUBLE | °C | Média da temperatura aparente. |
| humidade_media_pct, nebulosidade_media_pct | DOUBLE | % | Médias mensais. |
| radiacao_total_mj_m2 | DOUBLE | MJ/m² | Radiação acumulada no mês. |
| vento_max_kmh | DOUBLE | km/h | Maior rajada diária máxima do mês. |
| precipitacao_total_mm | DOUBLE | mm | Precipitação acumulada no mês. |
| graus_dia_aquecimento | DOUBLE | °C·dia | Soma de (18 − Tm) nos dias com Tm ≤ 15 °C (Eurostat). |
| graus_dia_arrefecimento | DOUBLE | °C·dia | Soma de (Tm − 21) nos dias com Tm ≥ 24 °C (Eurostat). |
| dias_max_30c, dias_geada | INTEGER | dias | Dias com máxima ≥ 30 °C e com mínima ≤ 0 °C. |
| fonte | VARCHAR | — | Origem e licença (Open-Meteo, CC BY 4.0). |

**iceberg.pordata.populacao_anual** — 1 390 linhas; chave `concelho_cod + ano`

| Campo | Tipo | Descrição |
| --- | --- | --- |
| concelho_cod, concelho_nome | VARCHAR | Concelho; o código foi obtido por correspondência do nome com a tabela de centroides. |
| ano | INTEGER | Ano de referência (2021–2025). |
| populacao | INTEGER (> 0) | População residente estimada (INE/PORDATA). É um valor anual, por isso não deve ser somado ao longo dos meses. |

**MongoDB energia.open_meteo_raw** — 1 390 documentos; `_id` = `concelho_cod + "_" + ano`

| Campo | Tipo | Descrição |
| --- | --- | --- |
| _id | String | Chave natural, por exemplo `1106_2024`. |
| concelho.cod, concelho.nome | String | Concelho. |
| ano | Int | Ano da resposta. |
| localizacao | GeoJSON Point | `[lon, lat]` da célula ERA5; índice 2dsphere. |
| resposta | Documento | JSON devolvido pela API, sem alterações (`daily.time` e as nove listas diárias, `daily_units`, `elevation`…). |
| linhagem | Documento | fonte, licença, modelo, run_id, ingested_at_utc, url, sha256, chave S3 de origem e coordenadas pedidas. |
| carregado_em | Date | Data e hora da carga no MongoDB. |

**Metadados técnicos:** cada JSON da zona raw do Open-Meteo tem um recibo `.meta.json` com run_id, data de ingestão, URL, modelo, variáveis, coordenadas, SHA-256, tamanho, número de dias e nulos. O snapshot partilhado tem um `MANIFEST.json` com o SHA-256 de cada ficheiro. Os relatórios de qualidade ficam em `s3://curated/open_meteo/_qualidade/`.

<a id="sec-77"></a>

## 3. Arquitetura e infraestrutura

### 3.1. Fluxo geral de processamento

```mermaid
flowchart TD
 E["E-REDES · CSV"] --> R[("SeaweedFS · raw")]
 M["Open-Meteo · JSON + recibos"] --> R
 P["PORDATA · XLSX → CSV"] --> R
 R --> C["Python · curadoria e validação"]
 C --> Q[("curated · Parquet")]
 Q --> L["Cópia local · analytics/input"]
 L --> S["Spark"]
 S --> A[("analytics · tabelas Iceberg")]
 S --> K["Catálogo REST"]
 T["Trino"] --> K
 T -->|leitura S3| A
 R -->|JSON Open-Meteo| V["Verificar SHA-256"]
 V -->|upsert| D[("MongoDB · 1 390 documentos")]
 classDef storage fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
 class R,Q,A,D storage
```

*Figura 1 — Arquitetura implementada em 13/12/2026: armazenamento S3 em zonas, processamento Spark, consulta Iceberg/Trino e NoSQL MongoDB. A tabela integrada materializada é trabalho futuro.*

O SeaweedFS armazena as zonas raw, curated e analytics como buckets S3. Na camada raw ficam os dados originais ou convertidos de entrada; em curated são produzidos ficheiros Parquet e relatórios de qualidade; em analytics encontra-se o warehouse Iceberg. O Spark escreve tabelas e os metadados correspondentes no catálogo REST; o Trino utiliza o mesmo catálogo e acede aos ficheiros via S3.

### 3.2. Serviços e configuração Docker

| Serviço | Imagem / função | Estado evidenciado |
| --- | --- | --- |
| seaweedfs | chrislusf/seaweedfs:latest; porta S3 8333 | Executado; dados nos buckets raw, curated e analytics. |
| s3-init | AWS CLI; criação idempotente dos três buckets | Executado; termina com sucesso (Exited 0). |
| iceberg-rest | apache/iceberg-rest-fixture:1.10.1; porta 18181:8181 | Healthy, catálogo persistido em volume SQLite. |
| spark-iceberg | tabulario/spark-iceberg:3.5.5_1.8.1 | Up; job E-REDES executado em Spark 3.5.5. |
| trino | trinodb/trino:484; porta local 8085 | Healthy; consultas SQL reais executadas. |
| mongodb | mongo:8.0; porta 127.0.0.1:27017; projeto energia-nosql | Healthy; 1 390 documentos; escrita e leitura demonstradas. |

O Compose analítico foi criado separadamente em src/docker-compose-analytics.yml, porque o container energy-seaweedfs já existia num projeto Docker anterior. A rede externa `bigdata-teste-20261210-224510_default` foi identificada por docker inspect e partilhada com os novos serviços, evitando conflitos e preservando o volume de dados. A variável SEAWEEDFS_NETWORK é específica daquela instalação; noutro computador tem de ser adaptada.

```yaml
services:
  iceberg-rest:
    image: apache/iceberg-rest-fixture:1.10.1
    volumes: [iceberg_catalog:/catalog]
    networks: [seaweed_network]
  spark-iceberg:
    image: tabulario/spark-iceberg:3.5.5_1.8.1
    networks: [seaweed_network]
  trino:
    image: trinodb/trino:484
    networks: [seaweed_network]
networks:
  seaweed_network:
    external: true
    name: ${SEAWEEDFS_NETWORK:?Definir variavel no CMD}
```

Excerto representativo. O ficheiro integral contém as portas, credenciais locais, montagens de scripts e propriedades e deve ser usado para execução; não se deve substituir o Compose operacional por esta apresentação abreviada.

### 3.3. Persistência, organização S3 e modelo de acesso

| Zona | Objeto ou prefixo | Finalidade |
| --- | --- | --- |
| raw | raw/e-redes/consumos-2021-2025.csv | CSV original consumos. |
| raw | raw/open_meteo/daily/ano=AAAA/concelho=CCCC.json | Resposta JSON por concelho/ano. |
| raw | raw/pordata/populacao_por_municipio_2021-2025.csv | CSV convertido do XLSX. |
| curated | curated/e-redes/consumo_mensal_2021-2025.parquet | Consumo agregado mensal. |
| curated | curated/pordata/populacao_por_municipio_2021-2025.parquet | População municipal anual validada. |
| curated | curated/open_meteo/daily/ano=AAAA/open_meteo_daily_AAAA.parquet | Clima diário; 5 ficheiros, 507 628 linhas, validado. |
| analytics | analytics/warehouse/e_redes/consumo_mensal_2021_2025 | Tabela Apache Iceberg criada e consultada. |
| analytics | analytics/warehouse/open_meteo/clima_diario | Tabela Apache Iceberg diária (507 628 linhas). |
| analytics | analytics/warehouse/open_meteo/clima_mensal | Tabela Apache Iceberg mensal (16 680), junção com a E-REDES. |

<a id="sec-91"></a>

## 4. Implementação técnica e explicação do código

### 4.1. E-REDES — ingestão RAW

O programa src/ingest/e_redes/raw.py constrói o endereço de exportação do dataset Opendatasoft, filtra os meses 2021-01 a 2025-12 e descarrega o CSV. A função verificar() usa csv.DictReader com delimitador `;`, testa campos obrigatórios e compara o conjunto de períodos observados com os 60 meses esperados. Em seguida, boto3 envia o CSV para o bucket raw e head_object confirma que o tamanho guardado coincide com o ficheiro. A opção --ficheiro permite testar uma exportação local e --so-validar evita a escrita.

```python
DATASET = "3-consumos-faturados-por-municipio-ultimos-10-anos"
FILTRO = "data >= '2021-01' and data <= '2025-12'"
CHAVE = "e-redes/consumos-2021-2025.csv"
# csv.DictReader(..., delimiter=";")
# verifica campos obrigatorios e conjunto de 60 meses
s3.upload_file(str(caminho), "raw", CHAVE,
               ExtraArgs={"ContentType": "text/csv"})
```

### 4.2. E-REDES — curadoria, agregação e reconciliação

O programa src/ingest/e_redes/curated.py lê novamente o CSV de raw, representa consumos como Decimal e valida o formato ano-mês. Exclui as categorias “OUTROS” da população municipal (mas contabiliza-as separadamente para reconciliação). Confirma os códigos territoriais face aos 278 códigos do ficheiro CAOP e agrega por (concelho_cod, ano, mes), somando as linhas de níveis de tensão e outros desdobramentos sem perder precisão decimal. Gera dois objetos Parquet com Snappy: dimensão de 278 concelhos e tabela mensal com 16 680 observações. Finalmente relê os objetos S3 e compara as tabelas PyArrow.

```python
mensal = defaultdict(Decimal)
# Em cada registo municipal valido:
mensal[codigo, ano, mes] += Decimal(r["energia_ativa_kwh"])
# Registos OUTROS sao contados separadamente.
municipal = sum(mensal.values())
if municipal + outros != total:
    raise ValueError("Falhou a reconciliacao com o CSV")
# Paquet: decimal128(20,3); upload e leitura de confirmacao
```

Os testes registados demonstram 268 899 linhas RAW, 1 477 linhas OUTROS, 305 linhas com valores individuais negativos, 16 680 observações CURATED e soma reconciliada. Os valores negativos individuais não correspondem a consumos mensais agregados negativos.

### 4.3. CAOP — transformação geográfica

A transformação territorial utiliza geopandas e pyogrio para extrair a camada municipal do GeoPackage da DGT. Agrupa geometrias por DTMN, projeta para EPSG:3763, determina um centroide ou ponto garantidamente interior e converte as coordenadas para WGS84. O resultado é gravado em src/data/open_meteo/centroides/concelhos_centroides.csv, com área, método do ponto e proveniência. Todos os passos podem ser reconstruídos através de centroides_concelhos.py, desde que o GeoPackage original esteja disponível fora do Git.

```python
gdf = gdf.to_crs(3763)
centroide = gdf.geometry.centroid
dentro = gdf.geometry.contains(centroide)
ponto = centroide.where(dentro, gdf.geometry.representative_point())
ponto_wgs = gpd.GeoSeries(ponto, crs=3763).to_crs(4326)
```

### 4.4. Open-Meteo — ingestão REST com retoma e metadados

O módulo src/ingest/open_meteo/open_meteo_ingest.py cria 1 390 tarefas para 278 concelhos × cinco anos. Cada pedido GET à Historical Weather API inclui a localização, o intervalo anual, o modelo era5_seamless, o fuso Europe/Lisbon e nove variáveis meteorológicas. Antes de escrever no armazenamento, o JSON é validado quanto ao bloco daily, número de dias e existência das séries. A estrutura de destinos permite executar o mesmo código sobre uma pasta local ou sobre o SeaweedFS.

A lógica de controlo de falhas é relevante: até cinco tentativas de rede e erros 5xx com espera exponencial e jitter; para HTTP 429 por minuto, pausa de 60 s; para limites horários/diários, interrupção limpa. A opção --max-pedidos limita a carga por execução e --pausa evita ultrapassar quotas. Um pedido bem-sucedido grava primeiro o JSON e depois um recibo `.meta.json` contendo o SHA-256, datas, variáveis, coordenadas e run_id. A presença do recibo permite retomar a ingestão sem repetir pedidos já concluídos.

```python
chave = f"open_meteo/daily/ano={ano}/concelho={cod}.json"
chave_meta = chave.replace(".json", ".meta.json")
if destino.existe(chave_meta):
    saltados += 1
    continue
r = pedir(sessao, params)
meta["sha256"] = hashlib.sha256(r.content).hexdigest()
destino.gravar(chave, r.content)       # resposta original
destino.gravar(chave_meta, json.dumps(meta).encode("utf-8"))
```

Entre 6 e 8 de dezembro, registámos falhas de ligação e respostas HTTP 429 ao atingirmos os limites diários da API. Retomámos a recolha até concluirmos os 1 390 pedidos. Para permitir a reutilização dos dados sem repetir os pedidos à API, exportámos o ficheiro `open_meteo_raw_v1.tar.gz` com o manifesto `MANIFEST.json` e publicámo-lo no GitHub com a etiqueta `dados-open-meteo-v1`.

### 4.5. Open-Meteo — transformação para Parquet

O script src/transform/open_meteo_raw_to_curated.py converte o objeto JSON com listas por variável em linhas diárias, acrescenta concelho, data, mês e metadados de linhagem. O esquema PyArrow é explícito: tipos DATE, strings e FLOAT64. O ano não é gravado dentro do ficheiro para evitar duplicação com o prefixo de partição ano=AAAA. Por cada ano, verifica duplicados da chave concelho/data, número de dias por concelho, nulos, intervalos meteorológicos plausíveis e a coerência entre temperaturas mínima, média e máxima. Os valores fora do intervalo são reportados, não removidos silenciosamente.

A saída é um Parquet ZSTD por ano em curated/open_meteo/daily/ano=AAAA/ e um relatório de qualidade em curated/open_meteo/_qualidade/daily_relatorio.json. A execução de 12/12/2026 gravou cinco ficheiros, entre 897 KB e 962 KB cada (cerca de 4,6 MB no total), com 278 concelhos e 101 470 linhas por ano (101 748 em 2024). O relatório regista zero concelhos em falta, zero duplicados da chave concelho/data, zero nulos, zero valores fora do intervalo plausível e zero incoerências entre mínima, média e máxima (evidências EV-10 e EV-11).

**Fluxo de ingestão e retoma do Open-Meteo**

```mermaid
flowchart LR
 A["278 concelhos × 5 anos"] --> B{"Resposta e recibo válidos?"}
 B -->|Sim| C["Reutilizar JSON"]
 B -->|Não| D["Pedir dados à API"]
 D --> E{"Resposta válida?"}
 E -->|Sim| F["Guardar JSON e depois recibo"]
 E -->|Não| G["Registar falha e retomar"]
 G -.-> B
 C --> H["Validar calendário e variáveis"]
 F --> H
 H --> I["5 Parquet anuais"]
 I --> J["507 628 pares concelho-dia"]
 J --> K["16 680 registos mensais"]
```

### 4.6. PORDATA — automatização Playwright e conversão de formatos

src/ingest/pordata/pipeline.py chama sequencialmente download.py, convert.py, batch.py e transform.py utilizando subprocess.run(..., check=True). O browser Chromium automatizado por Playwright visita a tabela filtrada na PORDATA, tenta gerir o aviso de cookies, espera o download e grava pordata_download.xlsx. O código usa headless=True, embora a documentação histórica registe testes visíveis durante a implementação. Este processo depende dos elementos HTML da plataforma; alterações aos seletores podem exigir manutenção.

convert.py abre a folha “Quadro” com header=12, usa as colunas A:G, filtra os níveis geográficos relevantes e exporta CSV UTF-8-sig. batch.py envia o CSV sem transformação adicional para raw/pordata/. Uma falha numa etapa do orquestrador interrompe a execução e devolve erro.

```python
STEPS = ["download.py", "convert.py", "batch.py", "transform.py"]
for step in STEPS:
    subprocess.run([sys.executable, str(BASE_DIR / step)],
                   cwd=BASE_DIR, check=True)
# convert.py -> Pandas read_excel(..., header=12, usecols="A:G")
# batch.py -> boto3.upload_file(..., "raw", "pordata/...")
```

### 4.7. PORDATA — unpivot, correspondência territorial e qualidade

transform.py filtra o CSV RAW para “Município”, converte a população de texto com separadores de milhares para inteiros, e aplica Pandas melt para passar do formato horizontal (uma coluna por ano) para formato vertical (uma linha por concelho/ano). Um merge com o CSV de centroides associa os códigos oficiais a partir dos nomes. Ao validar esta junção, obtivemos 1 390 linhas, sem correspondências em falta nem duplicados. A implementação atual valida ainda o número de registos, 278 municípios, anos 2021–2025, nulos e populações não positivas antes de criar o Parquet Snappy em memória. O script download_pordata_parquet.py copia o ficheiro do SeaweedFS para a pasta de entrada do Spark. O job pordata_to_iceberg.py cria a tabela anual, consultável no Trino como iceberg.pordata.populacao_anual.

```python
df = df[df["Âmbito Geográfico"] == "Município"].copy()
for year in ["2021", "2022", "2023", "2024", "2025"]:
    df[year] = df[year].str.replace(",", "").astype(int)
df = df.melt(id_vars=["municipality"], value_vars=years,
             var_name="year", value_name="population")
df = df.merge(centroids, on="municipality", how="left")
# 278 municipios x 5 anos = 1 390 linhas
```

A associação por nome é funcional nos dados que utilizámos, mas é mais frágil do que uma chave geográfica originalmente codificada. Nomes de municípios podem mudar ou conter diferenças tipográficas; recomenda-se manter uma tabela de correspondência auditável por código DTMN e verificar divergências em revisões futuras da fonte.

### 4.8. Apache Iceberg e catálogo REST

A camada analítica utiliza um catálogo REST persistido num volume Docker dedicado, com um ficheiro SQLite montado em /catalog. O Spark tem configurado o catálogo energia com Iceberg SparkCatalog, URI http://iceberg-rest:8181, warehouse s3://analytics/warehouse e S3FileIO. Para acesso ao SeaweedFS usa o endpoint Docker http://seaweedfs:8333 e path-style-access=true. A configuração encontra-se em spark-defaults.conf.

download_e_redes_parquet.py obtém uma cópia local do Parquet CURATED já validado. O job e_redes_to_iceberg.py verifica as 16 680 linhas, 278 municípios e soma decimal; cria o namespace e a tabela se ainda não existirem, evitando sobrescrita quando já existe; escreve formato Iceberg v2 com partição identitária por ano; relê a tabela e compara o resultado. Em 12/12/2026 foi criado o snapshot 6085330178261395655, com cinco ficheiros de dados e 16 680 registos.

```python
TARGET = "energia.e_redes.consumo_mensal_2021_2025"
spark.sql("CREATE NAMESPACE IF NOT EXISTS energia.e_redes")
if not spark.catalog.tableExists(TARGET):
    (frame.writeTo(TARGET).using("iceberg")
     .tableProperty("format-version", "2")
     .tableProperty("write.format.default", "parquet")
     .partitionedBy("ano").create())
# Depois: reler e validar contagem e SUM(consumo_kwh).
```

### 4.9. Trino — catálogo e SQL de validação

O Trino usa o catálogo iceberg, apontado para o mesmo REST Catalog através do ficheiro src/analytics/trino/iceberg.properties. A opção fs.s3.enabled=true, o endpoint S3, a região e o modo path-style permitem a leitura dos objetos no SeaweedFS. O script src/analytics/sql/validate_e_redes.sql reúne onze consultas apenas de leitura, executadas em 12/12/2026 com código de saída zero e saída arquivada em [docs/evidencias/evidencia_e_redes_trino.txt](../evidencias/evidencia_e_redes_trino.txt).

```sql
SELECT COUNT(*) AS registos,
       COUNT(DISTINCT concelho_cod) AS municipios,
       MIN(ano) AS primeiro_ano,
       MAX(ano) AS ultimo_ano,
       SUM(consumo_kwh) AS consumo_total_kwh
FROM iceberg.e_redes.consumo_mensal_2021_2025;
```

SHOW CREATE TABLE confirmou: Parquet, compressão ZSTD, Iceberg format_version=2, localização s3://analytics/warehouse/e_redes/consumo_mensal_2021_2025 e partitioning = ARRAY['ano']. A consulta aos metadados `$snapshots` demonstrou que a tabela possui um snapshot commitado e acessível pelo Trino.

### 4.10. Open-Meteo no Apache Iceberg

O job src/analytics/jobs/open_meteo_to_iceberg.py segue o padrão do job da E-REDES. Lê uma cópia local dos Parquet curated, obtida com download_open_meteo_parquet.py, e recupera a coluna ano a partir das pastas ano=AAAA. Antes de escrever, valida 507 628 linhas, 278 municípios e zero duplicados. Depois cria duas tabelas no catálogo REST, em Iceberg v2, Parquet ZSTD, particionadas por ano:

- energia.open_meteo.clima_diario: cópia fiel da camada curated, com 507 628 linhas.

- energia.open_meteo.clima_mensal: 16 680 linhas, com a mesma granularidade e chave da E-REDES. Inclui médias e extremos de temperatura, precipitação e radiação acumuladas, dias com máxima de 30 °C ou mais, dias de geada e graus-dia de aquecimento e de arrefecimento, com a definição do Eurostat (base 18 °C quando Tm ≤ 15 °C; base 21 °C quando Tm ≥ 24 °C).

```python
F.sum(F.when(tm <= 15, 18 - tm).otherwise(0.0)).alias("graus_dia_aquecimento")
F.sum(F.when(tm >= 24, tm - 21).otherwise(0.0)).alias("graus_dia_arrefecimento")
...
frame.writeTo("energia.open_meteo.clima_mensal").using("iceberg").partitionedBy("ano").create()
```

Tal como o job da E-REDES, o job não sobrescreve tabelas existentes e apenas as valida; a opção --recriar substitui-as de forma explícita. O ficheiro src/analytics/sql/validate_open_meteo.sql reúne onze consultas Trino só de leitura.

### 4.11. MongoDB — carga e modelo documental

O serviço MongoDB 8.0 é definido em src/docker-compose-nosql.yml como projeto Compose independente (energia-nosql), com volume persistente e porta restrita a 127.0.0.1. O script src/nosql/open_meteo_to_mongodb.py lê cada resposta da zona raw e o respetivo recibo, confirma o SHA-256 e constrói um documento com _id natural "CCCC_AAAA", a resposta original da API sem alterações, a localização da célula em GeoJSON e um bloco de linhagem (run_id, data de ingestão, URL, SHA-256 e chave S3 de origem).

```json
{ "_id": "1106_2024", "concelho": {"cod": "1106", "nome": "Lisboa"}, "ano": 2024,
  "localizacao": {"type": "Point", "coordinates": [-9.2, 38.7]},
  "resposta": { ...JSON original da API... },
  "linhagem": {"run_id": "...", "sha256": "...", "s3": "s3://raw/open_meteo/daily/ano=2024/concelho=1106.json"} }
```

A escrita usa ReplaceOne com upsert, em lotes de 100. A primeira carga inseriu 1 390 documentos; a segunda substituiu os mesmos 1 390 sem criar duplicados, o que demonstra a idempotência. São criados três índices: concelho_ano (único), ano e localizacao_2dsphere. O script src/nosql/mongodb_demo.py executa nove operações de demonstração.

<a id="sec-136"></a>

## 5. Validação e evidências

### 5.1. Regras de validação por fonte

| Fonte / camada | Controlo | Resultado / suporte |
| --- | --- | --- |
| CAOP / centroides | 278 códigos únicos e pontos interiores | 278 códigos, 276 centroides e 2 pontos representativos (CSV). |
| E-REDES RAW | Período, cabeçalho, linhas e tamanho S3 | 268 899 linhas; 60 meses; execução documentada. |
| E-REDES CURATED | Chaves, agregação decimal e reconciliação | 16 680 linhas; soma municipal verificada; captura CMD. |
| Open-Meteo RAW | Recibos, 365/366 dias, 9 variáveis e SHA-256 | 1 390 JSON; 1 390 hashes corretos; 507 628 dias; 0 nulos na amostra completa. |
| PORDATA CSV | Âmbito, volume e correspondência com centroides | 310 linhas, 278 municípios e 278 nomes alinhados. |
| PORDATA CURATED | Unpivot, 1 390 linhas, nulos e duplicados | Pipeline completa em 38,92 segundos. Parquet validado no SeaweedFS e tabela Iceberg validada no Trino (EV-07). |
| Open-Meteo CURATED | Parquet anual, qualidade e cobertura | 5 Parquet; 507 628 linhas; 0 em falta, nulos, duplicados, fora de intervalo ou incoerências (EV-10, EV-11). |
| Iceberg / Trino | Tabela, soma, chaves, schema e snapshots | 11 consultas concluídas com êxito (EV-04). |
| Open-Meteo Iceberg / Trino | Contagens, cobertura, reconciliação e junção | 11 consultas; 16 680/16 680 linhas E-REDES com clima (EV-12). |
| MongoDB | Carga, idempotência, índices e operações | 1 390 documentos; 2.ª carga sem duplicados; IXSCAN (EV-13). |

### 5.2. Reconciliação E-REDES RAW → CURATED → Iceberg

| Indicador | Valor comprovado |
| --- | --- |
| Registos RAW | 268 899 |
| Linhas OUTROS | 1 477 |
| Linhas RAW com consumo individual negativo | 305 |
| Registos CURATED e Iceberg | 16 680 |
| Municípios distintos | 278 |
| Cobertura territorial | 60 meses por município |
| Consumo RAW total | 230 494 351 778,000 kWh |
| Consumo OUTROS | 2 804 599 357,247 kWh |
| Consumo municipal CURATED / Iceberg / Trino | 227 689 752 420,753 kWh |
| Falhas nos testes SQL | 0 |

![Reconciliação E-REDES](../evidencias/imagens/image%2820261212-112159%29.png)

*Figura 2 — Captura original do teste de reconciliação RAW → CURATED da E-REDES (12/12/2026).*

### 5.3. Criação e verificação do snapshot Iceberg

O log integral do job Spark regista a escrita de cinco ficheiros de dados em Parquet, o commit do snapshot Iceberg e a leitura posterior de 16 680 registos, com consumo total coincidente. A tabela foi consultada pelo Trino através do mesmo catálogo, demonstrando interoperabilidade de escrita/leitura entre os dois motores.

![Criação da tabela Iceberg](../evidencias/imagens/evidencia_02_iceberg_e_redes.png)

*Figura 3 — Imagem formatada a partir do log Spark da criação da tabela Iceberg; não é uma captura original do terminal.*

### 5.4. Onze testes SQL no Trino

| Teste | Resultado |
| --- | --- |
| 01 · Descoberta da tabela | consumo_mensal_2021_2025 encontrada. |
| 02 · Resumo | 16 680 registos, 278 municípios, 2021–2025, 227 689 752 420,753 kWh. |
| 03 · Duplicados / nulos / períodos / negativos | 0 / 0 / 0 / 0. |
| 04 · Cobertura de municípios | 0 municípios com menos de 60 meses. |
| 05 · Séries anuais | 3 336 registos por ano; cinco totais disponíveis. |
| 06 · DDL | Parquet; ZSTD; Iceberg v2; particionado por ano. |
| 07 · Cobertura mensal | 60 meses, 278 observações em cada mês. |
| 08 · Consistência territorial | 0 linhas de conflito código/designação. |
| 09 · Campos territoriais | 0 nulos; 0 valores em branco. |
| 10 · Top 10 consumos | 10 municípios, Lisboa em primeiro. |
| 11 · Snapshots | Snapshot 6085330178261395655 e cinco ficheiros. |

Executámos os onze testes no Trino em 12/12/2026 e guardámos os resultados completos em EV-04. O comentário inicial do ficheiro SQL sobre os testes 07–11 é anterior a esta execução.

### 5.5. Validação dos dados do Open-Meteo e da PORDATA

Calculámos o SHA-256 do ficheiro `open_meteo_raw_v1.tar.gz` e analisámos os 1 390 ficheiros JSON e os respetivos recibos. Confirmámos 278 respostas por ano, os anos completos, o mesmo conjunto de códigos em cada período, nove variáveis de igual comprimento, hashes corretos de todas as respostas e integridade das 2 780 entradas do manifesto. SHA-256 do arquivo: cda253dc272d196360e2fe17ce4918ae893db0cce7bbaaca2cf4be232161966f. Não foram detetados nulos nas nove variáveis, mas esta inspeção não substitui a avaliação semântica de valores meteorológicos anómalos.

Executámos a curadoria meteorológica no SeaweedFS e guardámos o registo da execução e o relatório de qualidade (EV-10, EV-11). No Trino, onze consultas confirmaram 507 628 linhas diárias em 1 826 datas, sem duplicados, nulos ou incoerências; 365 ou 366 dias por município e ano; 16 680 linhas mensais que somam exatamente os 507 628 dias; e a reconciliação da precipitação total entre a tabela diária e a mensal, com diferença de 0,0 mm (EV-12).

A pipeline da PORDATA terminou em 38,92 segundos e o Parquet foi validado por leitura direta no SeaweedFS ([docs/evidencias/evidencia_pordata_curated.txt](../evidencias/evidencia_pordata_curated.txt)). Sete consultas no Trino confirmaram 1 390 registos, 278 concelhos em cada ano de 2021 a 2025, zero duplicados, zero linhas com nulos, zero populações não positivas e zero códigos de concelho inválidos. A consulta de metadados confirmou o snapshot Iceberg 1771473347895138697 com 1 390 registos ([docs/evidencias/evidencia_pordata_trino.txt](../evidencias/evidencia_pordata_trino.txt)).

### 5.6. Série temporal anual E-REDES

| Ano | Observações | Municípios | Energia (kWh) |
| --- | --- | --- | --- |
| 2021 | 3 336 | 278 | 44 038 494 060,210 |
| 2022 | 3 336 | 278 | 44 998 601 795,119 |
| 2023 | 3 336 | 278 | 45 193 550 966,288 |
| 2024 | 3 336 | 278 | 45 965 869 161,841 |
| 2025 | 3 336 | 278 | 47 493 236 437,295 |
| Total | 16 680 | 278 | 227 689 752 420,753 |

![Consumo anual de 2021 a 2025](figuras/consumo-anual.png)

*Figura 4 — Evolução anual do consumo elétrico agregado dos 278 municípios, a partir dos valores SQL validados.*

A série apresenta crescimento de aproximadamente 7,845% entre 2021 e 2025, de 44,038 para 47,493 TWh. Este crescimento é uma observação descritiva; não permite inferir causalmente o efeito da meteorologia ou da população sem a integração final e um modelo de análise apropriado.

### 5.7. Evidências NoSQL (MongoDB)

O output de src/nosql/mongodb_demo.py está em [docs/evidencias/evidencia_mongodb.txt](../evidencias/evidencia_mongodb.txt) (EV-13) e demonstra as seguintes operações:

- Contagem: 1 390 documentos, 278 concelhos, 5 anos e 4 índices.

- Leitura por chave (Lisboa 2024, find_one por _id) e leitura com projeção $slice dos primeiros sete dias.

- Escrita: insert_one, update_one e delete_many numa coleção de anotações, e $set na coleção principal.

- Agregação: concelhos mais quentes em 2025 — Vila Real de Santo António 19,5 °C, Mértola 19,3 °C, Faro 19,0 °C.

- Agregação sobre listas embebidas ($filter, $size): dias acima de 35 °C em 2024 — Alandroal e Moura, 45 dias.

- Consulta geoespacial $nearSphere a 15 km de Lisboa: Lisboa, Amadora, Odivelas, Oeiras e Moita.

- explain(): a consulta por concelho e ano usa IXSCAN no índice concelho_ano, sem varrimento da coleção.

<a id="sec-172"></a>

## 6. Integração entre fontes e exploração analítica

### 6.1. Modelo de integração

A junção no Trino produz uma linha por concelho e mês (16 680 combinações). O Spark agrega o clima diário por mês. O Trino associa o consumo ao clima pelo código DTMN, ano e mês, e à população pelo código DTMN e ano. O código conserva os zeros iniciais. Na PORDATA, a correspondência com os nomes da tabela geográfica permite recuperar esse código.

**Esquema lógico das quatro tabelas Iceberg**

```mermaid
erDiagram
 CLIMA_MENSAL ||--|{ CLIMA_DIARIO : agrega
 CONSUMO_MENSAL ||--|| CLIMA_MENSAL : "concelho_cod + ano + mes"
 POPULACAO_ANUAL ||--|{ CONSUMO_MENSAL : "concelho_cod + ano"
 CONSUMO_MENSAL {
   string concelho_cod PK
   int ano PK
   int mes PK
   decimal consumo_kwh
 }
 CLIMA_DIARIO {
   string concelho_cod PK
   date data PK
 }
 CLIMA_MENSAL {
   string concelho_cod PK
   int ano PK
   int mes PK
 }
 POPULACAO_ANUAL {
   string concelho_cod PK
   int ano PK
   int populacao
 }
```

As chaves representam a granularidade validada. Cada valor anual da população corresponde a doze meses de consumo. Somá-lo ao longo desses meses multiplicaria a população por doze.

### 6.2. Transformações analíticas necessárias

- Meteorologia: AVG das temperaturas médias diárias, MIN de mínimas, MAX de máximas, SUM da precipitação e da radiação em agregados concelho/ano/mês; declarar como lidar com dias nulos.

- População: associar o valor anual a cada observação mensal sem interpolação automática; sinalizar a temporalidade do indicador.

- Consumo por residente: consumo_kwh / populacao, distinguindo indicador mensal do anual; evitar comparar totais absolutos sem contextualizar população.

- Qualidade de junção: validar 16 680 linhas antes e depois do join, identificar municípios/meses sem correspondência e impedir multiplicação de linhas.

- Análise: diferenciar associações estatísticas de causalidade e controlar sazonalidade, estrutura económica e autoconsumo quando possível.

### 6.3. Estado real da integração

A tabela iceberg.open_meteo.clima_mensal partilha a chave concelho_cod + ano + mes com a tabela iceberg.e_redes.consumo_mensal_2021_2025. O LEFT JOIN no Trino encontra clima para as 16 680 linhas de consumo, sem nenhuma sem correspondência. Numa primeira exploração, agregámos consumo e clima a nível nacional por mês (60 meses): a correlação entre o consumo total e os graus-dia de aquecimento médios é de 0,52, e com os graus-dia de arrefecimento é de 0,02. O perfil sazonal mostra o consumo mais elevado em janeiro (cerca de 4 168 GWh) e em dezembro, os meses com mais graus-dia de aquecimento.

Estes resultados são descritivos, não causais: o consumo E-REDES é faturado e pode desfasar-se do mês de utilização, e a média meteorológica atribui o mesmo peso a todos os concelhos. Em 13/12/2026, a população da PORDATA foi integrada com sucesso por consulta SQL, mediante a chave concelho_cod + ano. Falta materializar uma tabela de factos com a junção e aprofundar o tratamento de indicadores per capita para a Parte II.

### 6.4. Componente NoSQL

Escolhemos o MongoDB para guardar as respostas JSON semiestruturadas do Open-Meteo, por quatro razões:

- A API já devolve documentos, com metadados e listas diárias por variável.

- O padrão de acesso principal é a leitura por chave (um concelho num ano).

- O MongoDB permite consultas geoespaciais com índices 2dsphere.

- Complementa a análise colunar em Parquet e Iceberg, guardando o original e a sua linhagem.

O modelo é de um documento por concelho e ano (1 390 documentos de cerca de 20 KB, muito abaixo do limite de 16 MB), com as listas diárias embebidas, para que a leitura típica seja uma única operação por _id. Afastámos as alternativas: chave-valor não permite consultas por campo nem geoespaciais; Cassandra é excessiva para este volume e não tem agregações flexíveis; uma base de grafos não se justifica, porque não há relações a explorar. A justificação completa, os índices e os padrões de acesso estão em [docs/ingestao/open_meteo/06_mongodb.md](../ingestao/open_meteo/06_mongodb.md).

<a id="sec-191"></a>

## 7. Particionamento, consistência, replicação e segurança

### 7.1. Particionamento

Na zona raw do Open-Meteo, a chave S3 é organizada por ano e concelho, permitindo transferências seletivas e reprocessamento. Em curated, o script meteorológico grava um ficheiro Parquet por ano e reserva ano=AAAA como partição de diretório; a PORDATA conserva um Parquet único por se tratar de apenas 1 390 linhas; a tabela E-REDES no Iceberg usa partição identitária por ano (cinco partições e cinco ficheiros no primeiro snapshot). Este critério é adequado para filtros de ano, mas deve ser reavaliado com dados mais volumosos ou consultas intensivas por concelho. No Iceberg, as duas tabelas do Open-Meteo são também particionadas por ano: cerca de 100 mil linhas por partição na diária e 3 336 na mensal, o que corresponde a filtros temporais e a uma junção alinhada com a E-REDES. No MongoDB, o volume (cerca de 30 MB) não justifica sharding; se crescesse, por exemplo com dados horários, a chave de shard seria {concelho.cod, ano}, para que a leitura típica fique num só shard, evitando o ano isolado, que concentraria as escritas do ano corrente.

### 7.2. Consistência e mecanismos de recuperação

A ingestão meteorológica usa recibos .meta.json escritos depois da resposta para evitar considerar um objeto incompleto como concluído. A exportação partilhada possui manifesto SHA-256. A E-REDES reconcilia a soma RAW com a combinação CURATED + OUTROS e confirma o conteúdo Parquet após upload. O Apache Iceberg adiciona commits de metadados e snapshots que permitem leituras consistentes da tabela analítica. Os dados não são transações distribuidas entre as três fontes: a consistência global do futuro join exige controlo de versões e um manifesto por execução. No MongoDB, cada escrita num documento é atómica e a carga é idempotente, porque usa upsert por _id natural; a fonte da verdade continua a ser a zona raw, a partir da qual o MongoDB pode ser reconstruído.

### 7.3. Replicação e disponibilidade

Utilizámos uma única instância local do SeaweedFS com um volume persistente. Confirmámos que os dados se mantinham após o reinício do serviço. Não configurámos a replicação de volumes nem testámos a recuperação após a falha de um nó ou da máquina anfitriã. Um volume Docker não substitui uma cópia de segurança independente. O catálogo REST usa SQLite num volume Docker e constitui também um ponto único de falha. O MongoDB corre também como instância única; em produção usaríamos um replica set de três nós com writeConcern majority, para não perder escritas confirmadas, e leituras analíticas em secundários (secondaryPreferred), aceitando um ligeiro atraso.

### 7.4. Segurança, licenciamento e ética

As portas dos serviços expostos ao anfitrião foram ligadas a 127.0.0.1, reduzindo acessos remotos acidentais. Todavia, as credenciais S3 any/any são adequadas apenas para laboratório e não devem ser publicadas como modelo de produção. Deve-se utilizar autenticação efetiva, credenciais externas aos ficheiros, privilégios mínimos e cópias de segurança. A origem Open-Meteo requer atribuição; a E-REDES e a CAOP têm condições próprias que devem ser respeitadas. Quanto à PORDATA, ainda precisamos de confirmar as condições específicas de redistribuição. Os datasets descritos contêm estatísticas agregadas, sem identificadores pessoais diretos.

<a id="sec-200"></a>

## 8. Reprodutibilidade e guia de execução

### 8.1. Pré-requisitos e organização

Para reproduzir o projeto é necessário Docker Desktop com motor Linux ativo, Git e Python com as dependências de cada pipeline. A raiz contém [src](../../src) e [docs](..). Os testes estão em [src/tests](../../src/tests) e os resultados em [docs/evidencias](../evidencias). Os exemplos usam CMD na raiz do repositório. O Git não deve conter segredos, grandes bases de origem, ambientes .venv ou volumes Docker. Os scripts do projeto exigem Python 3.13 em algumas execuções locais; Spark corre num contentor com Java e bibliotecas correspondentes. A PORDATA utiliza Chromium através do Playwright.

### 8.2. Iniciar o Object Storage com segurança

```bat
:: CMD na raiz do repositório
:: Ambiente novo (sem container antigo com o mesmo nome):
docker compose -p bigdata-lake -f src\docker-compose.yml up -d
docker compose -p bigdata-lake -f src\docker-compose.yml ps -a
:: Rede deste exemplo: bigdata-lake_default
set SEAWEEDFS_NETWORK=bigdata-lake_default
```

Se o container energy-seaweedfs já existir, não iniciar um segundo projeto Compose com o mesmo container_name. Deve ser usada a rede do projeto original, identificada por docker inspect energy-seaweedfs, preservando o volume existente. Não executar docker compose down -v. Na instalação efetivamente validada foi utilizada SEAWEEDFS_NETWORK=bigdata-teste-20261210-224510_default.

### 8.3. Ingestões e curadoria

```bat
:: Exemplo de pipeline E-REDES
python src\ingest\e_redes\raw.py
python src\ingest\e_redes\curated.py
python src\tests\e_redes\validate_raw_curated_e_redes.py
python src\tests\e_redes\validate_curated_e_redes.py

:: Open-Meteo — colocar o snapshot externo na raiz antes de importar
python src\ingest\open_meteo\open_meteo_snapshot.py importar open_meteo_raw_v1.tar.gz
python src\transform\open_meteo_raw_to_curated.py --modo s3

:: PORDATA
python src\ingest\pordata\pipeline.py
python src\tests\pordata\validate_pordata_curated.py
```

Estes comandos devem ser executados apenas após instalar as dependências e verificar a disponibilidade das fontes/ficheiros. O download PORDATA depende do website; o Open-Meteo dispõe de snapshot versionado para evitar múltiplas chamadas. A execução de raw.py novamente pode substituir o objeto S3 com uma revisão recente dos dados; para uma reprodução estritamente idêntica deve usar-se um ficheiro de origem arquivado e versionado.

### 8.4. Spark/Iceberg e Trino

```bat
:: Usar a rede definida em 8.2
docker compose -p energia-analytics -f src\docker-compose-analytics.yml up -d
docker compose -p energia-analytics -f src\docker-compose-analytics.yml ps -a
python src\analytics\download_e_redes_parquet.py
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/e_redes_to_iceberg.py
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --execute "SHOW CATALOGS"
```

O job é conservador: se a tabela já existir, não recria nem substitui automaticamente o conteúdo; valida o estado existente. Para demonstrar reprodutibilidade total noutro ambiente pode criar-se um novo warehouse vazio, mas não apagar dados ou snapshots de um ambiente partilhado.

### 8.5. Executar os onze testes SQL e arquivar evidências

```bat
docker compose -p energia-analytics -f src\docker-compose-analytics.yml exec -T trino trino --file /dev/stdin --output-format ALIGNED < src\analytics\sql\validate_e_redes.sql > "%TEMP%\validacao_e_redes.txt" 2>&1
echo Codigo de saida: %ERRORLEVEL%
type "%TEMP%\validacao_e_redes.txt"
```

A execução original terminou com código de saída 0. Os onze resultados estão em [docs/evidencias/evidencia_e_redes_trino.txt](../evidencias/evidencia_e_redes_trino.txt). O exemplo guarda a nova saída na pasta temporária para preservar a evidência original.

### 8.6. Open-Meteo: curadoria, Iceberg e MongoDB

Se a curadoria da secção 8.3 já terminou, começar pela transferência do Parquet. Consultar os guias de [snapshot](../ingestao/open_meteo/04_partilha_snapshot.md), [curadoria](../ingestao/open_meteo/05_curated.md), [MongoDB](../ingestao/open_meteo/06_mongodb.md), [Iceberg e Trino](../ingestao/open_meteo/07_iceberg_trino.md).

```bat
python src/transform/open_meteo_raw_to_curated.py --modo s3
python src/analytics/download_open_meteo_parquet.py
docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/open_meteo_to_iceberg.py
docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T trino trino --file /dev/stdin --output-format ALIGNED < src/analytics/sql/validate_open_meteo.sql
pip install pymongo
docker compose -p energia-nosql -f src/docker-compose-nosql.yml up -d
python src/nosql/open_meteo_to_mongodb.py
python src/nosql/mongodb_demo.py
```

### 8.7. PORDATA e validação conjunta

Com as tabelas de consumo e clima carregadas, executar os passos seguintes e comparar a saída com [docs/evidencias/evidencia_integracao_3_fontes.txt](../evidencias/evidencia_integracao_3_fontes.txt). Esperam-se 16 680 chaves únicas e zero faltas de clima ou população.

```bat
python src/analytics/download_pordata_parquet.py
docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T spark-iceberg spark-submit /opt/work/jobs/pordata_to_iceberg.py
docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T trino trino --file /dev/stdin --output-format ALIGNED < src/analytics/sql/validate_pordata.sql
docker compose -p energia-analytics -f src/docker-compose-analytics.yml exec -T trino trino --file /dev/stdin --output-format ALIGNED < src/analytics/sql/validate_integracao_3_fontes.sql
```

<a id="sec-218"></a>

## 9. Estado da implementação face ao enunciado

| Requisito da Parte I | Estado nesta versão | Evidência / ressalva |
| --- | --- | --- |
| Pelo menos 2 fontes heterogéneas | Comprovado | Integrámos dados da E-REDES, do Open-Meteo e da PORDATA. |
| Ingestão batch | Implementado; evidências diversas | Três pipelines Python; logs e documentação. |
| Object Storage compatível com S3 | Comprovado na execução documentada | SeaweedFS, buckets raw/curated/analytics. |
| Parquet na zona curated | Comprovado para E-REDES, Open-Meteo e PORDATA | Logs e relatório de qualidade do Open-Meteo (EV-10, EV-11). A validação direta do Parquet PORDATA consta de EV-07. |
| Tabela Apache Iceberg povoada | Comprovado | E-REDES (16 680), Open-Meteo diária (507 628) e mensal (16 680) e PORDATA anual (1 390). |
| Sistema NoSQL com escrita/leitura | Comprovado | MongoDB 8.0; 1 390 documentos; 9 operações (EV-13). |
| Dicionário e metadados | Comprovado | Dicionário por tabela Iceberg e documento MongoDB (2.6); recibos .meta.json e MANIFEST.json com SHA-256. |
| Particionamento/replicação/consistência | Discutido; replicação não demonstrada | Ano no Iceberg; snapshot, volume persistente; sem redundância. |
| Reprodução, código e evidências | Implementado e documentado | Scripts, guias de execução e evidências de validação das três fontes, Iceberg, Trino e MongoDB. Reprodução integral em ambiente limpo por demonstrar. |
| Integração das três fontes | Comprovada em SQL | Junção E-REDES × Open-Meteo × PORDATA validada no Trino, com 16 680 registos únicos e zero correspondências em falta (EV-14). Materialização prevista para a Parte II. |

A componente NoSQL tem 1 390 documentos carregados em MongoDB e o respetivo script de demonstração de leituras, escritas, agregações e índices. As três fontes encontram-se carregadas em Iceberg e disponíveis no Trino. Em 13/12/2026, a integração SQL E-REDES × Open-Meteo × PORDATA devolveu 16 680 linhas, sem faltas de clima ou de população. A materialização de uma tabela final e a exploração analítica aprofundada ficam para a Parte II.

<a id="sec-222"></a>

## 10. Conclusões e trabalho futuro

O projeto apresenta uma base arquitetural operacional para analisar o consumo de energia elétrica em Portugal: fontes heterogéneas documentadas, ingestão batch, armazenamento RAW com rastreabilidade, curadoria Parquet, quatro tabelas Iceberg efetivas acessíveis no Spark e no Trino e uma base de dados NoSQL em MongoDB. A consulta de integração entre as três fontes cobriu as 16 680 observações mensais, sem registos sem correspondência meteorológica ou populacional.

A principal conclusão técnica é a distinção entre infraestrutura, dados preparados e facto integrado. Confirmámos a junção lógica das três fontes em SQL por (concelho_cod, ano, mes) e (concelho_cod, ano), sem necessidade de materializar a tabela para cumprir a Parte I. Na Parte II será útil criar uma tabela analítica integrada e persistente, acrescentar indicadores por residente, comparar padrões anuais e sazonais e aprofundar as análises de qualidade, segurança e visualização. As evidências técnicas devem corresponder a comandos realmente executados.

<a id="sec-225"></a>

## Referências e fontes técnicas

E-REDES — Portal de dados abertos, “Consumos faturados por município — últimos 10 anos”. https://e-redes.opendatasoft.com/explore/dataset/3-consumos-faturados-por-municipio-ultimos-10-anos/

Open-Meteo — Historical Weather API. https://open-meteo.com/en/docs/historical-weather-api

PORDATA — População residente: total (INE / Fundação Francisco Manuel dos Santos). https://www.pordata.pt/municipios/populacao+residente+total-359

Direção-Geral do Território — CAOP 2025. https://www.dgterritorio.gov.pt/cartografia/cartografia-tematica/caop

Apache Iceberg — Documentação técnica. https://iceberg.apache.org/docs/

Trino — Documentação do conector Iceberg. https://trino.io/docs/current/connector/iceberg.html

MongoDB — Documentação (modelação de documentos, índices 2dsphere, replica sets). https://www.mongodb.com/docs/manual/

Eurostat — Cooling and heating degree days (metadados nrg_chdd). https://ec.europa.eu/eurostat/cache/metadata/en/nrg_chdd_esms.htm

SeaweedFS — Projeto e documentação técnica. https://github.com/seaweedfs/seaweedfs

Repositório do projeto — [código](../../src), [guias de ingestão](../ingestao) e [resultados das validações de 12 e 13 de dezembro de 2026](../evidencias).

Enunciado_BigData_Parte 1.pdf — Projeto Integrado de Big Data, Mestrado em Informática Aplicada, 2026/2027.

<a id="sec-238"></a>

## Anexo A — Inventário do código e das configurações

| Artefacto | Função / conteúdo |
| --- | --- |
| [src/docker-compose.yml](../../src/docker-compose.yml) | Object Storage SeaweedFS e criação inicial dos buckets. |
| [src/docker-compose-analytics.yml](../../src/docker-compose-analytics.yml) | Catálogo REST Iceberg, Spark e Trino na rede externa do SeaweedFS. |
| [src/ingest/e_redes/raw.py](../../src/ingest/e_redes/raw.py) | Download batch Opendatasoft e escrita RAW. |
| [src/ingest/e_redes/curated.py](../../src/ingest/e_redes/curated.py) | Agregação mensal, dicionário de concelhos e Parquet. |
| [src/data/open_meteo/centroides/centroides_concelhos.py](../../src/data/open_meteo/centroides/centroides_concelhos.py) | Criação de 278 coordenadas a partir de CAOP 2025. |
| [src/ingest/open_meteo/open_meteo_ingest.py](../../src/ingest/open_meteo/open_meteo_ingest.py) | API meteorológica, retries, quotas e S3 RAW. |
| [src/ingest/open_meteo/open_meteo_snapshot.py](../../src/ingest/open_meteo/open_meteo_snapshot.py) | Exportação/importação verificada e manifesto. |
| [src/transform/open_meteo_raw_to_curated.py](../../src/transform/open_meteo_raw_to_curated.py) | JSON diário em Parquet anual e controlos de qualidade. |
| [src/ingest/pordata/download.py](../../src/ingest/pordata/download.py)<br>[src/ingest/pordata/convert.py](../../src/ingest/pordata/convert.py)<br>[src/ingest/pordata/batch.py](../../src/ingest/pordata/batch.py)<br>[src/ingest/pordata/transform.py](../../src/ingest/pordata/transform.py)<br>[src/ingest/pordata/pipeline.py](../../src/ingest/pordata/pipeline.py) | Cinco etapas de ingestão e transformação da população. |
| [src/analytics/jobs/e_redes_to_iceberg.py](../../src/analytics/jobs/e_redes_to_iceberg.py) | Carga Spark e confirmação da tabela Iceberg. |
| [src/analytics/spark-defaults.conf](../../src/analytics/spark-defaults.conf) | Configuração Spark REST + S3. |
| [src/analytics/trino/iceberg.properties](../../src/analytics/trino/iceberg.properties) | Conector Iceberg, REST e SeaweedFS. |
| [src/analytics/sql/validate_e_redes.sql](../../src/analytics/sql/validate_e_redes.sql) | Onze validações SQL apenas de leitura. |
| [src/tests/e_redes/validate_curated_e_redes.py](../../src/tests/e_redes/validate_curated_e_redes.py)<br>[src/tests/e_redes/validate_raw_curated_e_redes.py](../../src/tests/e_redes/validate_raw_curated_e_redes.py) | Testes RAW e CURATED e reconciliação. |
| [src/docker-compose-nosql.yml](../../src/docker-compose-nosql.yml) | Serviço MongoDB 8.0 com volume persistente. |
| [src/nosql/open_meteo_to_mongodb.py](../../src/nosql/open_meteo_to_mongodb.py) | Carga raw → MongoDB com verificação SHA-256 e upsert. |
| [src/nosql/mongodb_demo.py](../../src/nosql/mongodb_demo.py) | Nove operações de escrita, leitura, agregação, geoespacial e explain. |
| [src/analytics/download_open_meteo_parquet.py](../../src/analytics/download_open_meteo_parquet.py) | Cópia local dos Parquet curated para o Spark. |
| [src/analytics/jobs/open_meteo_to_iceberg.py](../../src/analytics/jobs/open_meteo_to_iceberg.py) | Tabelas Iceberg clima_diario e clima_mensal. |
| [src/analytics/sql/validate_open_meteo.sql](../../src/analytics/sql/validate_open_meteo.sql) | Onze consultas Trino, incluindo a junção com a E-REDES. |
| [src/tests/pordata/validate_pordata_curated.py](../../src/tests/pordata/validate_pordata_curated.py) | Validação da população anual. |
| [src/analytics/download_pordata_parquet.py](../../src/analytics/download_pordata_parquet.py) | Transferência do Parquet para o Spark. |
| [src/analytics/jobs/pordata_to_iceberg.py](../../src/analytics/jobs/pordata_to_iceberg.py) | Carga da população anual. |
| [src/analytics/sql/validate_pordata.sql](../../src/analytics/sql/validate_pordata.sql) | Validação da PORDATA. |
| [src/analytics/sql/validate_integracao_3_fontes.sql](../../src/analytics/sql/validate_integracao_3_fontes.sql) | Cobertura e unicidade da junção. |

<a id="sec-241"></a>

## Anexo B — Inventário de evidências originais

Os caminhos são relativos à raiz do repositório. As ligações apontam para os ficheiros atuais. Os registos históricos sem cópia local estão assinalados.

| Identificador | Arquivo | Conteúdo / estatuto |
| --- | --- | --- |
| EV-01 | [docs/evidencias/imagens/image(20261212-112159).png](../evidencias/imagens/image%2820261212-112159%29.png) | Captura original: reconciliação E-REDES RAW e CURATED. |
| EV-02 | [docs/evidencias/imagens/evidencia_02_iceberg_e_redes.png](../evidencias/imagens/evidencia_02_iceberg_e_redes.png) | Imagem derivada de texto do log Spark: tabela Iceberg e commit. |
| EV-03 | Log integral ausente do repositório | Log integral da escrita Spark e validação. |
| EV-04 | [docs/evidencias/evidencia_e_redes_trino.txt](../evidencias/evidencia_e_redes_trino.txt) | Onze consultas Trino e resultados, código de saída zero. |
| EV-05 | Listagem histórica ausente do repositório | Catálogos do Trino incluindo iceberg. |
| EV-06 | [GitHub Release dados-open-meteo-v1](https://github.com/rodbbranco/trabalho_big_data/releases/tag/dados-open-meteo-v1): open_meteo_raw_v1.tar.gz / MANIFEST.json | 1 390 JSON + 1 390 recibos, verificáveis por SHA-256. |
| EV-07 | [docs/ingestao/pordata/pordata.md](../ingestao/pordata/pordata.md)<br>[docs/evidencias/evidencia_pordata_curated.txt](../evidencias/evidencia_pordata_curated.txt)<br>[docs/evidencias/evidencia_pordata_trino.txt](../evidencias/evidencia_pordata_trino.txt) | Guia, log da execução completa, validação do Parquet e resultados das sete consultas Trino. |
| EV-08 | [docs/ingestao/open_meteo](../ingestao/open_meteo) | Decisões, testes API, ingestão e snapshot meteorológico. |
| EV-09 | [docs/evidencias/imagens](../evidencias/imagens) | Capturas complementares de Docker, Git, preparação e validações E-REDES; ver originais. |
| EV-10 | [docs/evidencias/evidencia_open_meteo_curated.txt](../evidencias/evidencia_open_meteo_curated.txt) | Log da curadoria Open-Meteo: 5 anos gravados, 0 erros. |
| EV-11 | [docs/evidencias/evidencia_open_meteo_qualidade.json](../evidencias/evidencia_open_meteo_qualidade.json) | Relatório de qualidade Open-Meteo por ano. |
| EV-12 | [docs/evidencias/evidencia_open_meteo_trino.txt](../evidencias/evidencia_open_meteo_trino.txt) | Onze consultas Trino Open-Meteo e junção com a E-REDES. |
| EV-13 | [docs/evidencias/evidencia_mongodb.txt](../evidencias/evidencia_mongodb.txt) | Output das nove operações MongoDB. |
| EV-14 | [docs/evidencias/evidencia_integracao_3_fontes.txt](../evidencias/evidencia_integracao_3_fontes.txt) | Junção das três fontes no Trino. |

<a id="sec-245"></a>

## Anexo C — Critérios de aceitação adicionais propostos

| Validação adicional | Critério de aceitação |
| --- | --- |
| Open-Meteo Curated (S3) | Cinco Parquet anuais presentes; 278 municípios por ano; 507 628 linhas; chave concelho/data única; relatório de qualidade guardado. |
| PORDATA Curated (S3) | 1 390 linhas; 278 municípios; sem nulos, duplicados ou populações não positivas. |
| NoSQL | Instância em execução; coleção/documentos carregados; pelo menos uma escrita e uma consulta evidenciadas. |
| Integração conjunta | Consulta SQL validada em 13/12/2026: 16 680 linhas, zero sem clima e sem população. Materialização futura. |
| Resiliência | Reinício com volumes preservados; exportação/restore testados; explicação da ausência de replicação real. |
| Documentação | Comandos reproduzíveis, URLs e licenças, dicionário, screenshots e logs autenticados. |
