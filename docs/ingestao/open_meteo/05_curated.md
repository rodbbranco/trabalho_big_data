# Passo 5 — Transformação Open-Meteo RAW → CURATED (Parquet)

> Projeto Integrado de Big Data | Portugal Continental, 2021–2025  
> Estado documental: **o script existe no repositório; as validações abaixo devem ser executadas e os resultados guardados pelo responsável da fonte**. A presença do código, só por si, não demonstra que o Parquet CURATED foi produzido no ambiente conjunto.

## 1. Objetivo e entradas

O script `src/transform/open_meteo_raw_to_curated.py` transforma as respostas diárias históricas do Open-Meteo, previamente guardadas como JSON no SeaweedFS, num conjunto de Parquet por ano. O código lê os dados `raw/open_meteo/daily/ano=AAAA/concelho=CODIGO.json` e só aceita respostas que possuam o respetivo ficheiro de metadados `.meta.json`.

Para partilhar a RAW sem repetir os pedidos à API, consultar o guia [`04_partilha_snapshot.md`](04_partilha_snapshot.md). O snapshot documentado tem **1 390 pares JSON/metadados** (278 municípios × 5 anos). A conversão RAW→CURATED é um passo **distinto**, não substituído pelo snapshot.

## 2. Pré-requisitos e execução em CMD (raiz do repositório)

Ter o Docker Desktop e o SeaweedFS do grupo ativos e a zona `raw` já preenchida com os JSON; nunca remover os volumes existentes. No ambiente Python do projeto, instalar as dependências:

```cmd
python -m pip install pandas pyarrow boto3
```

Validar a presença do contentor sem criar uma segunda instância:

```cmd
docker ps --filter "name=energy-seaweedfs"
```

Executar a transformação usando o armazenamento S3 partilhado:

```cmd
python src\transform\open_meteo_raw_to_curated.py --modo s3
```

Para executar um ano de cada vez (por exemplo, 2024):

```cmd
python src\transform\open_meteo_raw_to_curated.py --modo s3 --anos 2024
```

**Atenção:** o modo por omissão é `local`. Para gravar efetivamente no SeaweedFS, incluir `--modo s3`. Não confundir o modo `local` de testes com a zona CURATED S3 do grupo.

## 3. Transformações realizadas pelo código

1. Lista os pares JSON e `.meta.json` na RAW para cada ano.
2. Converte cada resposta para linhas diárias por concelho, preservando a referência ao ficheiro original (`raw_sha256`) e à execução (`run_id`).
3. Ordena por `concelho_cod` e `data`, validando a chave `(concelho_cod, data)` contra duplicados.
4. Confirma, em cada município presente, 365 dias nos anos comuns e 366 em 2024; regista quantos dos 278 municípios ainda faltam.
5. Conta valores nulos nas variáveis e ocorrências fora de limites físicos plausíveis; verifica a coerência entre temperaturas mínima, média e máxima.
6. Cria uma tabela PyArrow com schema explícito e grava Parquet com compressão ZSTD, um objeto por ano.
7. Guarda um relatório JSON das verificações de qualidade.

**Limitação importante:** os valores nulos e anómalos são reportados, mas não provocam automaticamente falha; a falta de municípios é assinalada como aviso. Logo, código de saída `0` não demonstra, isoladamente, ausência de todos os problemas — é necessário consultar o relatório de qualidade.

## 4. Objetos de saída esperados

```text
s3://curated/open_meteo/daily/ano=2021/open_meteo_daily_2021.parquet
s3://curated/open_meteo/daily/ano=2022/open_meteo_daily_2022.parquet
s3://curated/open_meteo/daily/ano=2023/open_meteo_daily_2023.parquet
s3://curated/open_meteo/daily/ano=2024/open_meteo_daily_2024.parquet
s3://curated/open_meteo/daily/ano=2025/open_meteo_daily_2025.parquet
s3://curated/open_meteo/_qualidade/daily_relatorio.json
```

O campo `ano` não está duplicado dentro de cada Parquet: é representado pelo prefixo da partição `ano=AAAA`.

## 5. Dicionário de campos

| Campo | Tipo | Significado |
|---|---|---|
| `concelho_cod`, `concelho_nome` | texto | Município de referência |
| `data` | data | Dia da observação |
| `mes` | inteiro 8 bits | Mês da observação |
| `temperature_2m_mean/max/min` | números reais | Temperatura média, máxima e mínima (°C) |
| `apparent_temperature_mean` | número real | Sensação térmica média (°C) |
| `relative_humidity_2m_mean` | número real | Humidade relativa média (%) |
| `shortwave_radiation_sum` | número real | Radiação solar diária |
| `cloud_cover_mean` | número real | Nebulosidade média (%) |
| `wind_speed_10m_max` | número real | Velocidade máxima do vento |
| `precipitation_sum` | número real | Precipitação diária |
| `lat_celula`, `lon_celula`, `elevacao_m` | reais | Localização da grelha meteorológica |
| `modelo`, `run_id`, `raw_sha256` | texto | Modelo meteorológico e linhagem |

## 6. Verificações e evidências a recolher

Para um dataset totalmente completo de cinco anos e 278 municípios, a quantidade **teórica** de observações diárias é `278 × (365 + 365 + 365 + 366 + 365) = 507 628`. O valor deve ser confirmado pelos Parquet produzidos, e não assumido a partir da existência do snapshot RAW.

Conservar o output do comando e o objeto `s3://curated/open_meteo/_qualidade/daily_relatorio.json`; verificar as chaves `linhas`, `concelhos`, `concelhos_em_falta`, `duplicados_chave`, `nulos`, `fora_do_intervalo` e `incoerencias_min_med_max`. Registar explicitamente avisos e correções, caso existam.

A integração com E-REDES exige posteriormente agregação diária → mensal, preservando `(concelho_cod, ano, mes)`. A criação dessa tabela mensal combinada **não é feita por este script**.
